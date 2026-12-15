// Parity shim: installed as WBTRV32.DLL, it forwards every BTRCALL to two
// real implementations and reports where they disagree.
//
//   <shim dir>\WBTRV32.DLL                 this shim
//   <shim dir>\authoritative\WBTRV32.DLL   reference Btrieve (its result is
//                                          what the caller sees)
//   <shim dir>\comparative\WBTRV32.DLL     implementation under test
//
// Results go to <shim dir>\SHIM.LOG: every mismatch, plus a per-operation
// summary at unload. Create <shim dir>\SHIM.TRACE to also log every call.
#define WIN32_LEAN_AND_MEAN
#include <Windows.h>
#include <stdarg.h>
#include <share.h>
#include <stdio.h>
#include <string.h>

#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "..\..\btrieve\OperationCode.h"

#pragma comment(lib, "version.lib")

using namespace btrieve;

namespace {

typedef struct _tagMYPOSBLOCK {
  char authoritative[128];
  char comparative[128];
  char filename[256];
  // authoritative physical position -> comparative physical position, learned
  // from GetPosition so GetDirect can be replayed against the comparative side
  std::unordered_map<DWORD, DWORD> positions;
} MYPOSBLOCK, *LPMYPOSBLOCK;

typedef struct _tagCLIENTPOSBLOCK {
  uint64_t magic;
  LPMYPOSBLOCK lpMyPosBlock;
} CLIENTPOSBLOCK, *LPCLIENTPOSBLOCK;

const uint64_t magicValue = 0xDEADBEEFABCD1234;

typedef int(__stdcall* BTRCALLPTR)(WORD wOperation, LPVOID lpPositionBlock,
                                   LPVOID lpDataBuffer,
                                   LPDWORD lpdwDataBufferLength,
                                   LPVOID lpKeyBuffer, BYTE bKeyLength,
                                   CHAR sbKeyNumber);

struct OpStats {
  unsigned long calls = 0;
  unsigned long statusMismatches = 0;
  unsigned long dataMismatches = 0;
  unsigned long unmappedPositions = 0;
};

HMODULE hAuthoritative;
BTRCALLPTR authoritative;
HMODULE hComparative;
BTRCALLPTR comparative;

CRITICAL_SECTION lock;
FILE* logFile;
bool trace;
// Deliberately never freed: detach() still reads it at process exit, after
// static objects may already have been destroyed.
std::map<WORD, OpStats>* stats;

const char* opName(WORD op) {
  switch (op) {
    case Open: return "Open";
    case Close: return "Close";
    case Insert: return "Insert";
    case Update: return "Update";
    case Delete: return "Delete";
    case AcquireEqual: return "GetEqual";
    case AcquireNext: return "GetNext";
    case AcquirePrevious: return "GetPrevious";
    case AcquireGreater: return "GetGreater";
    case AcquireGreaterOrEqual: return "GetGreaterOrEqual";
    case AcquireLess: return "GetLess";
    case AcquireLessOrEqual: return "GetLessOrEqual";
    case AcquireFirst: return "GetFirst";
    case AcquireLast: return "GetLast";
    case Create: return "Create";
    case Stat: return "Stat";
    case Extend: return "Extend";
    case 19: return "BeginTransaction";
    case 20: return "EndTransaction";
    case 21: return "AbortTransaction";
    case GetPosition: return "GetPosition";
    case GetDirectChunkOrRecord: return "GetDirect";
    case StepNext: return "StepNext";
    case Stop: return "Stop";
    case Unlock: return "Unlock";
    case SetOwner: return "SetOwner";
    case ContinuousOperation: return "ContinuousOperation";
    case StatExtended: return "StatExtended";
    case LoginLogout: return "LoginLogout";
    case StepFirst: return "StepFirst";
    case StepLast: return "StepLast";
    case StepPrevious: return "StepPrevious";
    case StepNextExtended: return "StepNextExtended";
    case StepPreviousExtended: return "StepPreviousExtended";
    case QueryEqual: return "QueryEqual";
    case QueryNext: return "QueryNext";
    case QueryPrevious: return "QueryPrevious";
    case QueryGreater: return "QueryGreater";
    case QueryGreaterOrEqual: return "QueryGreaterOrEqual";
    case QueryLess: return "QueryLess";
    case QueryLessOrEqual: return "QueryLessOrEqual";
    case QueryFirst: return "QueryFirst";
    case QueryLast: return "QueryLast";
    default: return "?";
  }
}

// operations whose data buffer holds a record (or, for Get Direct/Chunk and
// Stat Extended, other data to compare) on success
bool returnsRecord(WORD op) {
  switch (op) {
    case AcquireEqual:
    case AcquireNext:
    case AcquirePrevious:
    case AcquireGreater:
    case AcquireGreaterOrEqual:
    case AcquireLess:
    case AcquireLessOrEqual:
    case AcquireFirst:
    case AcquireLast:
    case GetDirectChunkOrRecord:
    case StepFirst:
    case StepLast:
    case StepNext:
    case StepPrevious:
    case StatExtended:
      return true;
    default:
      return false;
  }
}

void logLine(const char* format, ...) {
  if (logFile == nullptr) {
    return;
  }
  SYSTEMTIME now;
  GetLocalTime(&now);
  fprintf(logFile, "%02u:%02u:%02u.%03u ", now.wHour, now.wMinute,
          now.wSecond, now.wMilliseconds);
  va_list args;
  va_start(args, format);
  vfprintf(logFile, format, args);
  va_end(args);
  fputc('\n', logFile);
  fflush(logFile);
}

void hexLine(const char* label, const BYTE* data, DWORD offset, DWORD length) {
  char buf[16 * 3 + 1];
  DWORD count = 0;
  for (DWORD i = offset; i < length && count < 16; ++i, ++count) {
    sprintf_s(buf + count * 3, sizeof(buf) - count * 3, "%02X ",
              static_cast<unsigned>(data[i]));
  }
  buf[count * 3] = '\0';
  logLine("    %s @%lu: %s", label, offset, buf);
}

std::string fileVersion(const char* path) {
  DWORD handle = 0;
  DWORD size = GetFileVersionInfoSizeA(path, &handle);
  if (size == 0) {
    return "no version info";
  }
  std::unique_ptr<BYTE[]> info(new BYTE[size]);
  VS_FIXEDFILEINFO* fixed = nullptr;
  UINT fixedLength = 0;
  if (!GetFileVersionInfoA(path, 0, size, info.get()) ||
      !VerQueryValueA(info.get(), "\\", reinterpret_cast<LPVOID*>(&fixed),
                      &fixedLength) ||
      fixed == nullptr) {
    return "no version info";
  }
  char buf[64];
  sprintf_s(buf, sizeof(buf), "%u.%u.%u.%u", HIWORD(fixed->dwFileVersionMS),
            LOWORD(fixed->dwFileVersionMS), HIWORD(fixed->dwFileVersionLS),
            LOWORD(fixed->dwFileVersionLS));
  return buf;
}

HMODULE loadImplementation(const std::string& path, BTRCALLPTR* entry) {
  // altered search path: the DLL's own directory is searched first for its
  // dependencies, then the usual order (which includes the board directory,
  // where the stock Btrieve engine files live)
  HMODULE module =
      LoadLibraryExA(path.c_str(), NULL, LOAD_WITH_ALTERED_SEARCH_PATH);
  if (module == NULL) {
    logLine("FATAL: cannot load %s (error %lu)", path.c_str(), GetLastError());
    return NULL;
  }
  *entry = reinterpret_cast<BTRCALLPTR>(GetProcAddress(module, "BTRCALL"));
  if (*entry == nullptr) {
    logLine("FATAL: %s has no BTRCALL export", path.c_str());
    return NULL;
  }
  logLine("loaded %s (version %s)", path.c_str(), fileVersion(path.c_str()).c_str());
  return module;
}

bool attach(HMODULE self) {
  InitializeCriticalSection(&lock);
  stats = new std::map<WORD, OpStats>();

  char selfPath[MAX_PATH];
  if (GetModuleFileNameA(self, selfPath, MAX_PATH) == 0) {
    return false;
  }
  std::string dir(selfPath);
  dir.erase(dir.find_last_of("\\/") + 1);

  // shared, so the log can be read (and other processes can append) while
  // the host is still running
  logFile = _fsopen((dir + "SHIM.LOG").c_str(), "a", _SH_DENYNO);
  trace = GetFileAttributesA((dir + "SHIM.TRACE").c_str()) !=
          INVALID_FILE_ATTRIBUTES;
  logLine("==== WBTRV32 parity shim (built " __DATE__ " " __TIME__
          ") started, trace %s",
          trace ? "ON" : "off");

  hAuthoritative =
      loadImplementation(dir + "authoritative\\WBTRV32.DLL", &authoritative);
  hComparative =
      loadImplementation(dir + "comparative\\WBTRV32.DLL", &comparative);
  return hAuthoritative != NULL && hComparative != NULL;
}

void detach(bool processTerminating) {
  if (stats != nullptr && logFile != nullptr) {
    logLine("==== summary (op: calls / status mismatches / data mismatches / "
            "unmapped GetDirect positions)");
    for (const auto& entry : *stats) {
      const OpStats& s = entry.second;
      logLine("  %3u %-20s %8lu / %lu / %lu / %lu", entry.first,
              opName(entry.first % 100),
              s.calls, s.statusMismatches, s.dataMismatches,
              s.unmappedPositions);
    }
  }
  // on process exit the other DLLs may already be gone; only unload them on
  // an explicit FreeLibrary of this shim
  if (!processTerminating) {
    if (hAuthoritative != NULL) {
      FreeLibrary(hAuthoritative);
      hAuthoritative = NULL;
    }
    if (hComparative != NULL) {
      FreeLibrary(hComparative);
      hComparative = NULL;
    }
  }
  if (logFile != nullptr) {
    fclose(logFile);
    logFile = nullptr;
  }
}

// Callers may declare a buffer longer than they own: the engine always passes
// key length 255, and real Btrieve never reads a Get's data buffer, so an
// oversized data length goes unnoticed there. Copy defensively, zero-filling
// whatever cannot be read, and return how many bytes were readable.
DWORD safeCopy(BYTE* dst, const void* src, DWORD length) {
  __try {
    memcpy(dst, src, length);
    return length;
  } __except (EXCEPTION_EXECUTE_HANDLER) {
    for (DWORD i = 0; i < length; ++i) {
      __try {
        dst[i] = static_cast<const BYTE*>(src)[i];
      } __except (EXCEPTION_EXECUTE_HANDLER) {
        memset(dst + i, 0, length - i);
        return i;
      }
    }
    return length;
  }
}

// Get Direct/Chunk subfunctions (see GetDirectChunk in wbtrv32.cpp)
const DWORD kRandomChunkIndirect = 0x80000001;
const DWORD kRectangleChunkIndirect = 0x80000003;
const DWORD kNextInRecordBias = 0x40000000;

// An indirect Get Direct/Chunk writes each chunk to an address its descriptor
// names, in the caller's memory, so the comparative side's copy of the
// descriptor is pointed at buffers of the shim's own instead. The caller then
// sees only the authoritative result, and the two can be compared.
class IndirectChunks {
 public:
  // Redirects the destinations in data, the comparative side's copy of the
  // data buffer. False if they're too large to mirror.
  bool redirect(BYTE* data, DWORD length) {
    // more than a record could ever fill
    const uint64_t kMaxMirrored = 16 * 1024 * 1024;
    const DWORD kMaxRows = 65536;
    // position, subfunction, number of chunks or rows
    const DWORD kHeader = 3 * sizeof(DWORD);

    DWORD subfunction, count;
    if (length < kHeader) {
      return true;
    }
    memcpy(&subfunction, data + 4, sizeof(subfunction));
    memcpy(&count, data + 8, sizeof(count));
    subfunction &= ~kNextInRecordBias;

    if (subfunction == kRandomChunkIndirect) {
      // offset, length, destination
      const DWORD entry = 2 * sizeof(DWORD) + sizeof(BYTE*);
      // a descriptor that doesn't fit is refused before anything is written
      if (count > (length - kHeader) / entry) {
        return true;
      }
      uint64_t total = 0;
      for (DWORD i = 0; i < count; ++i) {
        DWORD chunkLength;
        memcpy(&chunkLength, data + kHeader + i * entry + sizeof(DWORD),
               sizeof(chunkLength));
        total += chunkLength;
      }
      if (total > kMaxMirrored) {
        return false;
      }
      scratch.resize(static_cast<size_t>(total));
      DWORD offset = 0;
      for (DWORD i = 0; i < count; ++i) {
        BYTE* field = data + kHeader + i * entry;
        Row row;
        memcpy(&row.length, field + sizeof(DWORD), sizeof(row.length));
        memcpy(&row.authoritative, field + 2 * sizeof(DWORD),
               sizeof(row.authoritative));
        row.comparativeOffset = offset;
        BYTE* comparative = scratch.data() + offset;
        memcpy(field + 2 * sizeof(DWORD), &comparative, sizeof(comparative));
        rows.push_back(row);
        offset += row.length;
      }
    } else if (subfunction == kRectangleChunkIndirect) {
      // offset, bytes per row, distance between rows, user data, application
      // distance between rows
      const DWORD userDataAt = kHeader + 3 * sizeof(DWORD);
      const DWORD applicationDistanceAt = userDataAt + sizeof(BYTE*);
      if (length < applicationDistanceAt + sizeof(DWORD)) {
        return true;
      }
      DWORD bytesPerRow, applicationDistance;
      const BYTE* userData;
      memcpy(&bytesPerRow, data + kHeader + sizeof(DWORD),
             sizeof(bytesPerRow));
      memcpy(&userData, data + userDataAt, sizeof(userData));
      memcpy(&applicationDistance, data + applicationDistanceAt,
             sizeof(applicationDistance));
      if (count > kMaxRows ||
          uint64_t{count} * bytesPerRow > kMaxMirrored) {
        return false;
      }
      // the comparative side's rows are packed one after another
      scratch.resize(static_cast<size_t>(count) * bytesPerRow);
      for (DWORD i = 0; i < count; ++i) {
        rows.push_back(
            Row{userData + static_cast<size_t>(i) * applicationDistance,
                i * bytesPerRow, bytesPerRow});
      }
      BYTE* comparative = scratch.data();
      memcpy(data + userDataAt, &comparative, sizeof(comparative));
      memcpy(data + applicationDistanceAt, &bytesPerRow, sizeof(bytesPerRow));
    }
    return true;
  }

  bool empty() const { return rows.empty(); }

  // The first chunk or row whose bytes differ, over the bytes both sides
  // read, or -1. Chunks are read in order, each whole but the last.
  long firstDifference(DWORD authoritativeLength,
                       DWORD comparativeLength) const {
    DWORD remaining = min(authoritativeLength, comparativeLength);
    for (size_t i = 0; i < rows.size() && remaining > 0; ++i) {
      const DWORD length = min(rows[i].length, remaining);
      if (memcmp(rows[i].authoritative,
                 scratch.data() + rows[i].comparativeOffset, length) != 0) {
        return static_cast<long>(i);
      }
      remaining -= length;
    }
    return -1;
  }

  void logDifference(long chunk) const {
    const Row& row = rows[chunk];
    hexLine("authoritative", row.authoritative, 0, row.length);
    hexLine("comparative  ", scratch.data() + row.comparativeOffset, 0,
            row.length);
  }

 private:
  struct Row {
    // where the caller asked for it, and the authoritative side put it
    const BYTE* authoritative;
    // where the comparative side put it, in scratch
    DWORD comparativeOffset;
    DWORD length;
  };
  std::vector<Row> rows;
  std::vector<BYTE> scratch;
};

#pragma pack(push, 1)
struct StatFileSpec {
  WORD recordLength;
  WORD pageSize;
  BYTE numberOfKeys;
  BYTE fileVersion;
  DWORD recordCount;
  WORD fileFlags;
  BYTE numExtraPointers;
  BYTE physicalPageSize;
  WORD preallocatedPages;
};
struct StatKeySpec {
  WORD position;
  WORD length;
  WORD attributes;
  DWORD uniqueKeys;
  BYTE extendedDataType;
  BYTE nullValue;
  WORD reserved;
  BYTE number;
  BYTE acsNumber;
};
#pragma pack(pop)

// Compares the Stat fields The Major BBS reads (DFAAPI.C dfaCountRec,
// dfaRecLen, clckln): record count and length, number of keys, and each
// segment's position, length, flags and type. Page size, unique-key counts
// and trailing ACS tables are implementation details and are not compared.
void compareStat(const char* filename, const BYTE* auth, DWORD authLength,
                 const BYTE* comp, DWORD compLength, DWORD bufferLength,
                 OpStats& opStats) {
  const auto* a = reinterpret_cast<const StatFileSpec*>(auth);
  const auto* c = reinterpret_cast<const StatFileSpec*>(comp);
  char diff[512] = "";
  auto note = [&](const char* format, auto... args) {
    size_t used = strlen(diff);
    sprintf_s(diff + used, sizeof(diff) - used, format, args...);
  };
  if (a->recordLength != c->recordLength) {
    note(" reclen %u/%u", a->recordLength, c->recordLength);
  }
  if (a->numberOfKeys != c->numberOfKeys) {
    note(" keys %u/%u", a->numberOfKeys, c->numberOfKeys);
  }
  if (a->recordCount != c->recordCount) {
    note(" records %lu/%lu", a->recordCount, c->recordCount);
  }
  if ((a->fileFlags & 1) != (c->fileFlags & 1)) {
    note(" variable %u/%u", a->fileFlags & 1, c->fileFlags & 1);
  }
  // segments follow the file spec; stop at the first that is not in both
  const DWORD available = min(min(authLength, compLength), bufferLength);
  const auto* ak = reinterpret_cast<const StatKeySpec*>(a + 1);
  const auto* ck = reinterpret_cast<const StatKeySpec*>(c + 1);
  unsigned keys = 0;
  for (unsigned i = 0; keys < a->numberOfKeys &&
                       sizeof(StatFileSpec) + (i + 1) * sizeof(StatKeySpec) <=
                           available;
       ++i) {
    // attributes: compare the bits that change meaning (segmented, dups,
    // modifiable, binary, null, descending, extended type)
    const WORD mask = 0x015F;
    if (ak[i].position != ck[i].position || ak[i].length != ck[i].length ||
        (ak[i].attributes & mask) != (ck[i].attributes & mask) ||
        ak[i].extendedDataType != ck[i].extendedDataType) {
      note(" seg%u pos %u/%u len %u/%u attr %04X/%04X type %u/%u", i,
           ak[i].position, ck[i].position, ak[i].length, ck[i].length,
           ak[i].attributes, ck[i].attributes, ak[i].extendedDataType,
           ck[i].extendedDataType);
    }
    if (!(ak[i].attributes & 0x10)) {
      ++keys;
    }
  }
  if (*diff) {
    ++opStats.dataMismatches;
    logLine("STATINFO [%s]%s", filename, diff);
  }
}

}  // namespace

BOOL APIENTRY DllMain(HMODULE hModule, DWORD ul_reason_for_call,
                      LPVOID lpReserved) {
  switch (ul_reason_for_call) {
    case DLL_PROCESS_ATTACH:
      DisableThreadLibraryCalls(hModule);
      return attach(hModule) ? TRUE : FALSE;
    case DLL_PROCESS_DETACH:
      detach(lpReserved != nullptr);
      break;
  }
  return TRUE;
}

extern "C" int __stdcall BTRCALL(WORD wOperation, LPVOID lpPositionBlock,
                                 LPVOID lpDataBuffer,
                                 LPDWORD lpdwDataBufferLength,
                                 LPVOID lpKeyBuffer, BYTE bKeyLength,
                                 CHAR sbKeyNumber) {
  EnterCriticalSection(&lock);

  const WORD op = wOperation % 100;  // strip record-lock bias
  LPMYPOSBLOCK posBlock = nullptr;
  LPCLIENTPOSBLOCK clientPosBlock = nullptr;
  // Open and Create's new state, owned here until a successful Open hands it
  // to the caller's position block
  std::unique_ptr<MYPOSBLOCK> newPosBlock;

  if (op == Open || op == Create) {
    newPosBlock = std::make_unique<MYPOSBLOCK>();
    posBlock = newPosBlock.get();
    if (lpKeyBuffer != nullptr) {
      strncpy_s(posBlock->filename, reinterpret_cast<const char*>(lpKeyBuffer),
                _TRUNCATE);
    }
  } else if (lpPositionBlock != nullptr) {
    clientPosBlock = reinterpret_cast<LPCLIENTPOSBLOCK>(lpPositionBlock);
    if (clientPosBlock->magic == magicValue) {
      posBlock = clientPosBlock->lpMyPosBlock;
    }
  }
  const char* filename =
      posBlock != nullptr && *posBlock->filename ? posBlock->filename : "-";
  // Get Direct/Chunk is Get Direct with key number -2
  const bool chunks = op == GetDirectChunkOrRecord && sbKeyNumber == -2;
  const char* name = chunks ? "GetDirectChunk" : opName(op);

  // the comparative side gets private copies of every in/out buffer
  // Btrieve uses only the low word of the data length; The Major BBS leaves
  // garbage in the high word (DFAAPI.C btvu), so never size anything by it
  const DWORD inLength =
      lpdwDataBufferLength ? (*lpdwDataBufferLength & 0xFFFF) : 0;
  DWORD comparativeLength = inLength;
  std::unique_ptr<BYTE[]> comparativeData(
      lpDataBuffer != nullptr && inLength > 0 ? new (std::nothrow)
                                                    BYTE[inLength]
                                              : nullptr);
  if (comparativeData) {
    const DWORD readable =
        safeCopy(comparativeData.get(), lpDataBuffer, inLength);
    if (readable < inLength) {
      logLine("SHORTBUF %s (op %u, key %d) [%s] data length %lu declared, "
              "only %lu readable",
              name, wOperation, sbKeyNumber, filename, inLength,
              readable);
    }
  }
  BYTE comparativeKeyLength = bKeyLength;
  std::unique_ptr<BYTE[]> comparativeKey;
  if ((op == Open || op == Create) && posBlock != nullptr &&
      *posBlock->filename != '\0') {
    // Give the comparative side its own shadow file so in-place SQLite
    // conversion and writes never clobber stock Btrieve's file.
    std::string shadowPath = std::string(posBlock->filename) + ".comparative";
    if (op == Open &&
        GetFileAttributesA(shadowPath.c_str()) == INVALID_FILE_ATTRIBUTES &&
        GetFileAttributesA(posBlock->filename) != INVALID_FILE_ATTRIBUTES) {
      CopyFileA(posBlock->filename, shadowPath.c_str(), TRUE);
    }
    const size_t keySize = max(static_cast<size_t>(bKeyLength),
                               shadowPath.size() + 1);
    comparativeKey.reset(new BYTE[keySize]());
    memcpy(comparativeKey.get(), shadowPath.c_str(), shadowPath.size() + 1);
    comparativeKeyLength =
        static_cast<BYTE>(min(static_cast<size_t>(255), keySize));
  } else if (lpKeyBuffer != nullptr && bKeyLength > 0) {
    comparativeKey.reset(new BYTE[bKeyLength]);
    safeCopy(comparativeKey.get(), lpKeyBuffer, bKeyLength);
  }

  // GetDirect takes a physical position, which differs between the two
  // implementations: translate it through the map built by GetPosition
  bool skipComparative = false;
  OpStats& opStats = (*stats)[wOperation];
  ++opStats.calls;
  if (op == GetDirectChunkOrRecord && posBlock != nullptr &&
      comparativeData && inLength >= sizeof(DWORD)) {
    DWORD position;
    memcpy(&position, comparativeData.get(), sizeof(DWORD));
    auto it = posBlock->positions.find(position);
    if (it != posBlock->positions.end()) {
      memcpy(comparativeData.get(), &it->second, sizeof(DWORD));
    } else {
      skipComparative = true;
      ++opStats.unmappedPositions;
      logLine("UNMAPPED %s [%s] position %lu not seen via GetPosition; "
              "comparative call skipped",
              name, filename, position);
    }
  }

  IndirectChunks indirectChunks;
  if (chunks && comparativeData && !skipComparative &&
      !indirectChunks.redirect(comparativeData.get(), inLength)) {
    skipComparative = true;
    logLine("UNCOMPARED %s [%s] indirect chunks too large to mirror; "
            "comparative call skipped",
            name, filename);
  }

  auto callComparative = [&]() {
    return comparative(
        wOperation, posBlock == nullptr ? nullptr : posBlock->comparative,
        comparativeData.get(),
        lpdwDataBufferLength == nullptr ? nullptr : &comparativeLength,
        comparativeKey.get(), comparativeKeyLength, sbKeyNumber);
  };
  auto callAuthoritative = [&]() {
    return authoritative(
        wOperation, posBlock == nullptr ? nullptr : posBlock->authoritative,
        lpDataBuffer, lpdwDataBufferLength, lpKeyBuffer, bKeyLength,
        sbKeyNumber);
  };

  // on Open the comparative side goes first: it may convert the .DAT, which
  // the authoritative side would otherwise hold open
  int responseAuthoritative;
  int responseComparative = -1;
  if (op == Open) {
    responseComparative = callComparative();
    responseAuthoritative = callAuthoritative();
  } else {
    responseAuthoritative = callAuthoritative();
    if (!skipComparative) {
      responseComparative = callComparative();
    }
  }

  // Get Direct/Chunk returns what it read so far with status 22 and 103 too
  const bool returnsData =
      responseAuthoritative == 0 ||
      (chunks && (responseAuthoritative == 22 || responseAuthoritative == 103));

  if (trace) {
    logLine("%-20s op %3u key %2d [%s] auth %d comp %d len %lu/%lu",
            name, wOperation, sbKeyNumber, filename,
            responseAuthoritative, responseComparative,
            lpdwDataBufferLength ? *lpdwDataBufferLength : 0,
            comparativeLength);
  }

  if (!skipComparative) {
    if (responseAuthoritative != responseComparative) {
      ++opStats.statusMismatches;
      logLine("STATUS   %s (op %u, key %d) [%s] authoritative %d, "
              "comparative %d",
              name, wOperation, sbKeyNumber, filename,
              responseAuthoritative, responseComparative);
    } else if (responseAuthoritative == 0 && op == GetPosition &&
               posBlock != nullptr && comparativeData &&
               inLength >= sizeof(DWORD)) {
      DWORD a, c;
      memcpy(&a, lpDataBuffer, sizeof(DWORD));
      memcpy(&c, comparativeData.get(), sizeof(DWORD));
      posBlock->positions[a] = c;
    } else if (responseAuthoritative == 0 && op == Stat && comparativeData &&
               inLength >= sizeof(StatFileSpec)) {
      compareStat(filename, static_cast<const BYTE*>(lpDataBuffer),
                  *lpdwDataBufferLength, comparativeData.get(),
                  comparativeLength, inLength, opStats);
    } else if (returnsData && !indirectChunks.empty() &&
               lpdwDataBufferLength != nullptr) {
      // the data buffer still holds the descriptor; what was read is wherever
      // the descriptor sent it
      const DWORD authLength = *lpdwDataBufferLength;
      const long chunk =
          indirectChunks.firstDifference(authLength, comparativeLength);
      if (authLength != comparativeLength || chunk != -1) {
        ++opStats.dataMismatches;
        logLine("DATA     %s (op %u, key %d) [%s] length %lu vs %lu, "
                "first difference in chunk %ld",
                name, wOperation, sbKeyNumber, filename, authLength,
                comparativeLength, chunk);
        if (chunk != -1) {
          indirectChunks.logDifference(chunk);
        }
      }
    } else if (returnsData && returnsRecord(op) &&
               lpdwDataBufferLength != nullptr && comparativeData) {
      const DWORD authLength = *lpdwDataBufferLength;
      const BYTE* authData = static_cast<const BYTE*>(lpDataBuffer);
      DWORD diff = MAXDWORD;
      const DWORD common = min(min(authLength, comparativeLength), inLength);
      for (DWORD i = 0; i < common; ++i) {
        if (authData[i] != comparativeData[i]) {
          diff = i;
          break;
        }
      }
      if (authLength != comparativeLength || diff != MAXDWORD) {
        ++opStats.dataMismatches;
        logLine("DATA     %s (op %u, key %d) [%s] length %lu vs %lu, "
                "first difference at %ld",
                name, wOperation, sbKeyNumber, filename, authLength,
                comparativeLength, diff == MAXDWORD ? -1L : (long)diff);
        const DWORD from = diff == MAXDWORD ? 0 : diff & ~15UL;
        hexLine("authoritative", authData, from, min(authLength, inLength));
        hexLine("comparative  ", comparativeData.get(), from,
                min(comparativeLength, inLength));
      }
    }
  }

  // A failed Open, and Create (which leaves nothing open; the caller opens the
  // file afterwards), leave newPosBlock to be freed here.
  if (op == Open && responseAuthoritative != 0) {
    // the caller never sees this file as open: release the comparative side
    if (responseComparative == 0) {
      DWORD zero = 0;
      comparative(Close, posBlock->comparative, nullptr, &zero, nullptr, 0, 0);
    }
  } else if (op == Open) {
    memset(lpPositionBlock, 0, 128);
    clientPosBlock = reinterpret_cast<LPCLIENTPOSBLOCK>(lpPositionBlock);
    clientPosBlock->magic = magicValue;
    clientPosBlock->lpMyPosBlock = newPosBlock.release();
  } else if (op == Close && posBlock != nullptr && responseAuthoritative == 0) {
    memset(lpPositionBlock, 0, 128);
    // taken back from the caller's position block, where Open left it
    delete posBlock;
  }

  LeaveCriticalSection(&lock);
  return responseAuthoritative;
}
