#include "BtrieveDatabase.h"

#include <algorithm>
#include <memory>

#include "BtrieveException.h"
#include "Text.h"

namespace btrieve {

static size_t fread_s(void* ptr, size_t bytes, FILE* stream) {
  size_t numRead = fread(ptr, 1, bytes, stream);
  if (numRead != bytes) {
    throw BtrieveException(
        BtrieveError::IOError,
        "Failed to read all bytes, got %d, wanted %d, errno=%d", numRead, bytes,
        errno);
  }
  return numRead;
}

static int fseek_s(FILE* stream, long offset, int whence) {
  int ret = fseek(stream, offset, whence);
  if (ret != 0) {
    throw BtrieveException(
        BtrieveError::IOError,
        "Failed to seek in file to position [%d|%d], errno=%d", offset, whence,
        errno);
  }
  return ret;
}

static inline uint16_t toUint16(const void* ptr) {
  auto p = reinterpret_cast<const uint8_t*>(ptr);
  return p[0] | p[1] << 8;
}

static inline uint32_t toUint32(const void* ptr) {
  auto p = reinterpret_cast<const uint8_t*>(ptr);
  return p[0] | p[1] << 8 | p[2] << 16 | p[3] << 24;
}

static inline uint32_t getRecordPointer(std::basic_string_view<uint8_t> data) {
  // 2 byte high word -> 2 byte low word
  return static_cast<uint32_t>(toUint16(data.data())) << 16 |
         static_cast<uint32_t>(toUint16(data.data() + 2));
}

static uint32_t getRecordPointer(FILE* f, uint32_t offset) {
  uint8_t data[4];
  fseek_s(f, offset, SEEK_SET);
  fread_s(data, sizeof(data), f);
  return getRecordPointer(std::basic_string_view<uint8_t>(data, sizeof(data)));
}

// Fills set with all record pointers reachable from first.
static void getRecordPointerList(FILE* f, uint32_t first,
                                 std::unordered_set<uint32_t>& set) {
  while (first != 0xFFFFFFFF) {
    set.insert(first);

    first = getRecordPointer(f, first);
  }
}

static inline uint32_t getPageFromVariableLengthRecordPointer(
    std::basic_string_view<uint8_t> data) {
  // high low mid, yep - it's stupid
  return static_cast<uint32_t>(data[0]) << 16 | static_cast<uint32_t>(data[1]) |
         static_cast<uint32_t>(data[2]) << 8;
}

static void append(std::vector<uint8_t>& vector,
                   std::basic_string_view<uint8_t> data) {
  size_t vectorSize = vector.size();
  vector.resize(vectorSize + data.size());
  memcpy(vector.data() + vectorSize, data.data(), data.size());
}

BtrieveDatabase::FCRDATA BtrieveDatabase::validateDatabase(
    FILE* f, const uint8_t* firstPage) {
  const uint8_t* fcr = firstPage;
  FCRDATA fcrData;

  fcrData.fcrOffset = 0;

  v6 = fcr[0] == 'F' && fcr[1] == 'C' && fcr[2] == 0 && fcr[3] == 0;

  if (fcr[0] != 0 && fcr[1] != 0 && fcr[2] != 0 && fcr[3] != 0) {
    throw BtrieveException(
        BtrieveError::NotBtrieveFile,
        "Doesn't appear to be a v5 Btrieve database - bad header");
  }

  pageLength = toUint16(fcr + 0x8);
  if (pageLength < 512 || (pageLength & 0x1FF) != 0) {
    throw BtrieveException(
        BtrieveError::NotBtrieveFile,
        "Invalid PageLength, must be multiple of 512. Got %d", pageLength);
  }

  // find the valid FCR in v6
  if (v6) {
    uint8_t* wholePage = reinterpret_cast<uint8_t*>(alloca(pageLength));
    fseek_s(f, pageLength, SEEK_SET);
    fread_s(wholePage, pageLength, f);

    // check the usage count to find the active FCR
    uint32_t usageCount1 = toUint32(fcr + 4);
    uint32_t usageCount2 = toUint32(wholePage + 4);

    fcr = wholePage;

    // get the FCR based on usage counts, if first page we need to read in the
    // entire thing since pageLength might not equal 512 which we read initially
    if (usageCount1 > usageCount2) {
      fcrData.fcrOffset = 0;

      fseek_s(f, 0, SEEK_SET);
      fread_s(wholePage, pageLength, f);
    } else {
      fcrData.fcrOffset = pageLength;
    }
  } else {  // for v5 databases
    uint16_t versionCode = fcr[6] << 16 | fcr[7];
    switch (versionCode) {
      case 3:
      case 4:
      case 5:
        break;
      default:
        throw BtrieveException(BtrieveError::NotBtrieveFile,
                               "Invalid version code, expected 3/4/5, got %d",
                               versionCode);
    }

    bool needsRecovery = (fcr[0x22] == 0xFF && fcr[0x23] == 0xFF);
    if (needsRecovery) {
      if (needsRecovery) {
        throw BtrieveException(
            BtrieveError::IOError,
            "Cannot import Btrieve database since it's marked inconsistent and "
            "needs recovery.");
      }
    }
  }

  auto accelFlags = toUint16(fcr + 0xA);
  if (accelFlags != 0) {
    throw BtrieveException(BtrieveError::NotBtrieveFile,
                           "Invalid accel flags, got %d, expected 0",
                           accelFlags);
  }

  auto usrflgs = toUint16(fcr + 0x106);
  if ((usrflgs & 0x8) != 0) {
    // TODO HANDLE THIS CASE
    throw BtrieveException(BtrieveError::NotBtrieveFile,
                           "firstPage is compressed, cannot handle");
  }

  auto variableRecordFlags = fcr[0x38];

  if ((usrflgs & 0x8) && (variableRecordFlags || usrflgs & 0x1)) {
    recordType = CompressedVariable;
  } else if (v6 && usrflgs & 0x0800) {
    recordType = UsesVAT;
  } else if (usrflgs & 0x8) {
    recordType = Compressed;
  } else if (variableRecordFlags || usrflgs & 0x1) {
    if (variableRecordFlags == 0x00FD || usrflgs & 0x2) {
      recordType = VariableTruncated;
    } else {
      recordType = Variable;
    }
  } else {
    recordType = Fixed;
  }

  if (v6 && (fcr[0x76] != fcr[0x14])) {
    throw BtrieveException(BtrieveError::NotBtrieveFile,
                           "Key count and KAT key count differ!");
  }

  fseek_s(f, 0, SEEK_END);

  fileLength = ftell(f);

  pageCount = toUint16(fcr + 0x26) << 16 | toUint16(fcr + 0x28);

  recordCount = toUint16(fcr + 0x1A) << 16 | toUint16(fcr + 0x1C);

  recordLength = toUint16(fcr + 0x16);

  physicalRecordLength = toUint16(fcr + 0x18);

  keys.resize(toUint16(fcr + 0x14));

  fcrData.keyAttributeTableOffset =
      fcrData.fcrOffset + (fcr[0x78] | fcr[0x79] << 8);

  fcrData.deletedRecordPointer = getRecordPointer(
      std::basic_string_view<uint8_t>(fcr + 0x10, sizeof(uint32_t)));

  return fcrData;
}

bool BtrieveDatabase::isUnusedRecord(std::basic_string_view<uint8_t> data) {
  if (v6) {
    if (data.size() < 2) {  // will probably never happen, but yolo
      return true;
    }
    // first two bytes are usage count, which will be non-zero if used
    uint16_t usageCount = data[0] << 8 | data[1];
    return usageCount == 0;
  } else if (data.size() >= 4 &&
             data.substr(4).find_first_not_of(static_cast<uint8_t>(0)) ==
                 std::string_view::npos) {
    // additional validation, to ensure the record pointer is valid
    uint32_t offset = getRecordPointer(data);
    // sanity check to ensure the data is valid
    if (offset < fileLength) {
      return true;
    }
  }

  return false;
}

void BtrieveDatabase::loadRecords(
    FILE* f,
    std::function<LoadRecordResult(const std::basic_string_view<uint8_t>)>
        onRecordLoaded) {
  unsigned int recordsLoaded = 0;
  uint8_t* const data = reinterpret_cast<uint8_t*>(alloca(pageLength));
  const unsigned int recordsInPage = ((pageLength - 6) / physicalRecordLength);

  // v6 records live only on the current copy of each data ('D') page, in
  // logical page order; v5 pages are physical, starting at page 0.
  std::vector<uint32_t> dataPageOffsets;
  if (v6) {
    for (const auto& [logicalPage, page] : v6Pages) {
      if (page.type == 'D') {
        dataPageOffsets.push_back(page.fileOffset);
      }
    }
  } else {
    for (unsigned int i = 0; i < pageCount; i++) {
      dataPageOffsets.push_back(i * pageLength);
    }
  }

  for (const uint32_t pageOffset : dataPageOffsets) {
    // read in the entire page
    fseek_s(f, pageOffset, SEEK_SET);
    fread_s(data, pageLength, f);
    // Verify Data Page, high bit set on byte 5 (usage count)
    if ((data[0x5] & 0x80) == 0) {
      continue;
    }

    // page data starts 6 bytes in
    unsigned int recordOffset = 6;
    for (unsigned int j = 0; j < recordsInPage;
         j++, recordOffset += physicalRecordLength) {
      // Marked for deletion? Skip
      if (deletedRecordOffsets.count(pageOffset + recordOffset) > 0) {
        continue;
      }

      std::basic_string_view<uint8_t> record =
          std::basic_string_view<uint8_t>(data + recordOffset, recordLength);
      if (isUnusedRecord(record)) {
        // v5: unused records only appear at end-of-page (packed sequential),
        // so break is correct. v6: deleted records leave holes anywhere on
        // the page; live records can follow a deleted slot, so use continue.
        if (v6) {
          continue;
        }
        break;
      }

      if (v6) {
        record = std::basic_string_view<uint8_t>(data + recordOffset + 2,
                                                 recordLength);
      }

      LoadRecordResult loadRecordResult;

      if (isVariableLengthRecords()) {
        std::basic_string_view<uint8_t> physicalRecord =
            std::basic_string_view<uint8_t>(
                data + recordOffset + (v6 ? 2 : 0),
                physicalRecordLength - (v6 ? 2 : 0));

        std::vector<uint8_t> stream(record.size());
        memcpy(stream.data(), record.data(), record.size());

        getVariableLengthData(f, physicalRecord, stream);

        loadRecordResult = onRecordLoaded(
            std::basic_string_view<uint8_t>(stream.data(), stream.size()));
      } else {
        loadRecordResult = onRecordLoaded(record);
      }

      switch (loadRecordResult) {
        case LoadRecordResult::CANCEL_ENUMERATION:
          return;
        case LoadRecordResult::COUNT:
          ++recordsLoaded;
          break;
        case LoadRecordResult::SKIP_COUNT:
        default:
          break;
      }
    }

    if (recordsLoaded == recordCount) {
      goto finished_loaded;
    }
  }

finished_loaded:
  if (recordsLoaded != recordCount) {
    char message[128];
    snprintf(message, sizeof(message),
             "read %u records, but the file's header says it holds %u",
             recordsLoaded, recordCount);
    conversionWarning = message;
    fprintf(stderr, "%s\n", message);
  }
}

BtrieveError BtrieveDatabase::parseDatabase(
    const wchar_t* fileName, std::function<bool()> onMetadataLoaded,
    std::function<LoadRecordResult(const std::basic_string_view<uint8_t>)>
        onRecordLoaded,
    std::function<void()> onRecordsComplete) {
  FILE* rawFile = fopen(toStdString(fileName).c_str(), "rb");
  if (rawFile == nullptr) {
    fprintf(stderr, "Couldn't open %s: %d\n", toStdString(fileName).c_str(),
            errno);
    return BtrieveError::FileNotFound;
  }
  // ensures the file is closed even if any of the calls below throw
  struct FileCloser {
    void operator()(FILE* file) const {
      if (file) {
        fclose(file);
      }
    }
  };
  std::unique_ptr<FILE, FileCloser> f(rawFile);

  from(f.get());

  if (onMetadataLoaded() && getRecordCount() > 0) {
    loadRecords(f.get(), onRecordLoaded);
  }

  onRecordsComplete();

  return BtrieveError::Success;
}

bool BtrieveDatabase::loadPAT(FILE* f, std::string& acsName,
                              std::vector<char>& acs) {
  uint8_t* pat1 = reinterpret_cast<uint8_t*>(alloca(pageLength * 2));
  uint8_t* pat2 = pat1 + pageLength;  // pat2 is sequentially after pat1

  if (patOffsets.empty()) {
    throw BtrieveException(BtrieveError::NotBtrieveFile,
                           "PAT1 table is invalid");
  }
  fseek_s(f, patOffsets[0], SEEK_SET);  // normally the third page
  fread_s(pat1, pageLength * 2, f);

  if (pat1[0] != 'P' || pat1[1] != 'P') {
    throw BtrieveException(BtrieveError::NotBtrieveFile,
                           "PAT1 table is invalid");
  }
  if (pat2[0] != 'P' || pat2[1] != 'P') {
    throw BtrieveException(BtrieveError::NotBtrieveFile,
                           "PAT2 table is invalid");
  }

  // check out the usage count to find active pat1/2
  uint16_t usageCount1 = toUint16(pat1 + 4);
  uint16_t usageCount2 = toUint16(pat2 + 4);
  // scan page type code to find ACS/Index/etc pages
  uint8_t* activePat = (usageCount1 > usageCount2) ? pat1 : pat2;

  // enumerate all pages
  for (int i = 8; i < pageLength; i += 4) {
    uint8_t type = activePat[i + 1];
    const uint32_t pageNumber = patEntryPage(activePat + i);
    // codes are 'A' for ACS, D for fixed-length data pages, E for extra pages
    // and V for variable length pages index have high bit set
    if ((type & 0x80) != 0) {
      continue;
    }

    if (type == 'A') {
      loadACSAtPhysicalOffset(f, acsName, acs,
                              static_cast<uint32_t>(toFileOffset(pageNumber)));
    }

    if (type != 0 && type != 'A' && type != 'D' && type != 'E' && type != 'V') {
      throw BtrieveException(BtrieveError::NotBtrieveFile, "Bad PAT entry");
    }
  }

  return true;
}

bool BtrieveDatabase::loadACS(FILE* f, std::string& acsName,
                              std::vector<char>& acs, uint32_t logicalPage) {
  int32_t physicalOffset = logicalPageToPhysicalOffset(f, logicalPage);
  if (physicalOffset < 0) {
    throw BtrieveException(BtrieveError::InvalidACS,
                           "Can't map logical page %d to physical page",
                           logicalPage);
  }

  return loadACSAtPhysicalOffset(f, acsName, acs, physicalOffset);
}

bool BtrieveDatabase::loadACSAtPhysicalOffset(FILE* f, std::string& acsName,
                                              std::vector<char>& acs,
                                              uint32_t physicalOffset) {
  static const uint8_t ACS_PAGE_HEADER[] = {0, 0, 1, 0, 0, 0, 0xAC};

  unsigned char* acsPage = reinterpret_cast<unsigned char*>(alloca(pageLength));

  fseek_s(f, physicalOffset, SEEK_SET);
  fread_s(acsPage, pageLength, f);

  if (v6) {
    if (acsPage[1] != 'A' && acsPage[6] != 0xAC) {
      throw BtrieveException(BtrieveError::NotBtrieveFile,
                             "Bad v6 ACS header!");
    }
  } else {
    if (memcmp(acsPage, ACS_PAGE_HEADER, sizeof(ACS_PAGE_HEADER))) {
      acsName.clear();
      acs.clear();
      return false;
    }
  }

  // read the acs data
  char acsNameBuf[10];
  memcpy(acsNameBuf, acsPage + 7, 9);
  acsNameBuf[sizeof(acsNameBuf) - 1] = 0;
  // remove trailing spaces
  for (int i = strlen(acsNameBuf) - 1; i >= 0; --i) {
    if (acsNameBuf[i] != ' ') {
      break;
    }

    acsNameBuf[i] = 0;
  }

  acsName = acsNameBuf;

  acs.resize(ACS_LENGTH);
  memcpy(acs.data(), acsPage + 0xF, ACS_LENGTH);
  return true;
}

void BtrieveDatabase::loadKeyDefinitions(FILE* f, const uint8_t* firstPage,
                                         const FCRDATA& fcrData,
                                         const std::string& acsName,
                                         const std::vector<char>& acs) {
  const auto keyDefinitionLength = 0x1E;

  uint8_t data[512];
  size_t totalKeys = keys.size();
  unsigned int currentKeyNumber = 0;
  std::vector<uint32_t> keyOffsets;
  std::string multiAcsName;
  std::vector<char> multiAcs;
  const std::string* keyAcsName = &acsName;
  const std::vector<char>* keyAcs = &acs;

  keyOffsets.resize(totalKeys + 1);

  if (v6) {
    uint8_t* ptr = data;
    fseek_s(f, fcrData.keyAttributeTableOffset, SEEK_SET);
    fread_s(data, sizeof(uint16_t) * totalKeys, f);

    for (size_t i = 0; i < totalKeys; ++i, ptr += 2) {
      keyOffsets[i] = ptr[0] | ptr[1] << 8;
    }
  } else {
    const uint32_t keyDefinitionBase = 0x110;
    for (size_t i = 0; i < totalKeys; ++i) {
      keyOffsets[i] =
          static_cast<uint32_t>(keyDefinitionBase + (i * keyDefinitionLength));
    }
  }

  uint32_t keyOffset = keyOffsets[currentKeyNumber];

  while (currentKeyNumber < totalKeys) {
    fseek_s(f, keyOffset + fcrData.fcrOffset, SEEK_SET);
    fread_s(data, keyDefinitionLength, f);

    KeyDataType dataType;

    uint16_t attributes = toUint16(data + 0x8);
    if (attributes & UseExtendedDataType) {
      dataType = (KeyDataType)data[0x1C];
    } else {
      dataType = (attributes & OldStyleBinary) ? KeyDataType::OldBinary
                                               : KeyDataType::OldAscii;
    }

    // MultipleACS (NUMBERED_ACS) is two bits, and NOCASE_KEY reuses one of
    // them, so a case insensitive key without an ACS has only that bit set. A
    // null indicator segment ignores the ACS flag, and its 0x400 is DISTINCT.
    if ((attributes & MultipleACS) == MultipleACS &&
        dataType != KeyDataType::NullIndicator) {
      uint32_t acsLogicalPage = data[0x19] << 16 | toUint16(data + 0x1A);
      if (!loadACS(f, multiAcsName, multiAcs, acsLogicalPage)) {
        throw BtrieveException(BtrieveError::InvalidACS, "Can't load ACS");
      }

      keyAcsName = &multiAcsName;
      keyAcs = &multiAcs;
    } else {
      // a key without its own ACS uses the file's, not the previous key's
      keyAcsName = &acsName;
      keyAcs = &acs;
    }

    uint16_t offset = toUint16(data + 0x14);
    // v6 databases have that 2 byte usage count prefix, so account for that
    if (v6) {
      offset -= 2;
    }

    KeyDefinition keyDefinition(
        /* number= */ currentKeyNumber,
        /* length= */ toUint16(data + 0x16),
        /* offset= */ offset, dataType, attributes,
        /* segment= */ attributes & SegmentedKey,
        /* segmentOf= */
        (attributes & SegmentedKey) ? currentKeyNumber
                                    : static_cast<uint16_t>(0),
        /* segmentIndex= */ 0,
        /* nullValue= */ data[0x1D], *keyAcsName, *keyAcs);

    // If it's a segmented key, don't increment so the next key gets added to
    // the same ordinal as an additional segment
    if (!keyDefinition.isSegment()) {
      ++currentKeyNumber;
      // v6 has a table of key offsets; v5 has one entry per segment, back to
      // back, so the next key follows this entry
      keyOffset = v6 ? keyOffsets[currentKeyNumber]
                     : keyOffset + keyDefinitionLength;
    } else {
      keyOffset += keyDefinitionLength;
    }

    keys[keyDefinition.getNumber()].addSegment(keyDefinition);
  }

  for (auto& key : keys) {
    key.updateSegmentIndices();
  }
}

void BtrieveDatabase::from(FILE* f) {
  uint8_t firstPage[512];
  std::string acsName;
  std::vector<char> acs;

  fseek_s(f, 0, SEEK_END);
  long length = ftell(f);
  if (length < 0) {
    throw BtrieveException(BtrieveError::IOError,
                           "Failed to determine file length, errno=%d", errno);
  }
  fileLength = static_cast<unsigned int>(length);
  fseek_s(f, 0, SEEK_SET);

  if (fileLength < sizeof(firstPage)) {
    throw BtrieveException(
        BtrieveError::NotBtrieveFile,
        "File is too small to be a Btrieve database (%u bytes)", fileLength);
  }

  fread_s(firstPage, sizeof(firstPage), f);

  FCRDATA fcrData = validateDatabase(f, firstPage);

  if (v6) {
    locatePATs(f);
    loadPAT(f, acsName, acs);
    buildV6PageMap(f);
  } else {
    getRecordPointerList(f, fcrData.deletedRecordPointer, deletedRecordOffsets);

    loadACS(f, acsName, acs, 1);  // acs always on first page
  }

  loadKeyDefinitions(f, firstPage, fcrData, acsName, acs);
}

#pragma pack(push, 1)
typedef struct {  // (hi << 8 ) + lo = page
  uint8_t high;
  uint8_t low;
  uint8_t mid;
  uint8_t fragment;
} VRECPTR;
#pragma pack(pop)

static inline uint8_t getVRecordFragment(VRECPTR* x) { return x->fragment; }
static inline int32_t getVRecordPage(VRECPTR* x) {
  return static_cast<int32_t>((static_cast<int32_t>(x->high) << 16) |
                              (x->mid << 8) | x->low);
}

void BtrieveDatabase::getVariableLengthData(
    FILE* f, std::basic_string_view<uint8_t> recordData,
    std::vector<uint8_t>& stream) {
  uint8_t* const data = reinterpret_cast<uint8_t*>(alloca(pageLength));
  const unsigned int filePosition = ftell(f);
  VRECPTR Vrec =
      *reinterpret_cast<const VRECPTR*>(recordData.data() + recordLength);
  const uint16_t truncatedBytes =
      toUint16(recordData.data() + recordLength + 2);
  const uint16_t* fragpp = reinterpret_cast<uint16_t*>(data);
  uint8_t fragmentNumber;
  int32_t fragmentPhysicalOffset;
  int16_t fragmentIndex;
  int16_t fragmentOffset;
  int16_t fragmentLength;
  int16_t lofs;
  unsigned int fragmentsRead = 0;
  while (true) {
    fragmentNumber = getVRecordFragment(&Vrec);  // for multiple frags
    if (fragmentNumber > 254) {
      break;
    }

    fragmentPhysicalOffset =
        logicalPageToPhysicalOffset(f, getVRecordPage(&Vrec));
    if (fragmentPhysicalOffset < 0) {
      break;
    }

    fseek_s(f, fragmentPhysicalOffset, SEEK_SET);  // read page into buffer
    fread_s(data, pageLength, f);

    fragmentIndex = ((pageLength - 1) >> 1) - fragmentNumber;
    fragmentOffset = fragpp[fragmentIndex] & 0x7FFF;
    for (lofs = 1;; lofs++) {
      int prevIndex = fragmentIndex - lofs;
      if (prevIndex < 0) {
        throw BtrieveException(BtrieveError::NotBtrieveFile,
                               "Variable-length fragment chain has invalid "
                               "previous fragment marker");
      }
      if (fragpp[prevIndex] != (uint16_t)-1) {
        break;
      }
    }
    fragmentLength = (fragpp[fragmentIndex - lofs] & 0x7FFF) - fragmentOffset;

    const bool hasNextPointer = v6 || fragpp[fragmentIndex] & 0x8000;
    // a fragment must lie within the page and, if chained, hold the pointer
    // to the next one; otherwise this isn't the fragment the record points
    // at, and copying it would read past the page buffer
    if (fragmentLength < (hasNextPointer ? int16_t{sizeof(VRECPTR)} : 0) ||
        fragmentOffset + fragmentLength > pageLength) {
      throw BtrieveException(BtrieveError::NotBtrieveFile,
                             "Variable-length fragment %d on logical page %d "
                             "is out of bounds (offset %d, length %d)",
                             fragmentNumber, getVRecordPage(&Vrec),
                             fragmentOffset, fragmentLength);
    }

    if (++fragmentsRead > pageCount) {
      throw BtrieveException(BtrieveError::NotBtrieveFile,
                             "Variable-length fragment chain loops");
    }

    if (hasNextPointer) {
      Vrec = *reinterpret_cast<VRECPTR*>(data + fragmentOffset);
      fragmentOffset += sizeof(VRECPTR);
      fragmentLength -= sizeof(VRECPTR);
    } else {
      Vrec.low = Vrec.mid = Vrec.high = Vrec.fragment = 0xFF;
    }

    append(stream, std::basic_string_view<uint8_t>(data + fragmentOffset,
                                                   fragmentLength));
  }

  if (recordType == RecordType::VariableTruncated) {
    for (uint16_t i = 0; i < truncatedBytes; ++i) {
      stream.push_back(' ');
    }
  }

  fseek_s(f, filePosition, SEEK_SET);
}

int32_t BtrieveDatabase::logicalPageToPhysicalOffset(FILE* f,
                                                     int32_t logicalPage) {
  uint8_t unused;
  return lookupPATEntry(f, logicalPage, unused);
}

// Reads the PAT once for the given logical page and returns both the physical
// byte offset and the PAT type byte via outType.  Combining these avoids the
// double PAT read that would occur if logicalPageToPhysicalOffset() and
// logicalPagePATType() were called separately for the same page.
//
// outType receives:
//   'D' (0x44) — active data page
//   'V' (0x56) — variable-length data page
//   0x00        — shadow/inactive page
//   0x80        — index page
//   'A' (0x41)  — ACS page
//   'D'         — for v5 databases (no PAT type concept)
//   0xFF        — logical page out of range or PAT unreadable
//
// Returns: physical byte offset into the file, or -1 on failure.
int32_t BtrieveDatabase::lookupPATEntry(FILE* f, int32_t logicalPage,
                                        uint8_t& outType) {
  if (!v6) {
    outType = 'D';
    return logicalPage * pageLength;
  }

  // data and variable pages: their current copy, see buildV6PageMap()
  if (auto it = v6Pages.find(static_cast<uint32_t>(logicalPage));
      it != v6Pages.end()) {
    outType = it->second.type;
    return static_cast<int32_t>(it->second.fileOffset);
  }

  // go through the PAT
  uint32_t pat = 0;
  const int32_t pagesPerPAT = (pageLength / 4u) - 2u;

  // logical page can never be higher than max physical pages
  if (static_cast<uint32_t>(logicalPage) >= pageCount) {
    outType = 0xFF;
    return -1;
  }

  // not on the current page? if so page up
  while (logicalPage > pagesPerPAT) {
    logicalPage -= pagesPerPAT;
    ++pat;
  }
  if (pat >= patOffsets.size()) {
    outType = 0xFF;
    return -1;
  }

  uint8_t* pat1 = reinterpret_cast<uint8_t*>(alloca(pageLength * 2));
  uint8_t* pat2 = pat1 + pageLength;

  const uint32_t physicalOffset = patOffsets[pat];
  if (static_cast<uint64_t>(physicalOffset) + pageLength * 2u > fileLength) {
    // we overflowed, this is junk
    outType = 0xFF;
    return -1;
  }

  // read two pages worth, for pat1 and pat2 sequentially stored
  fseek_s(f, physicalOffset, SEEK_SET);
  fread_s(pat1, pageLength * 2, f);

  // A valid PAT page starts with the two-byte sequence 'P', 'P'.
  // Reject only when neither copy has a valid header — i.e. both are corrupt.
  // Use || within each page's check so a single bad byte doesn't mask the
  // other page's validity (matches the logic in loadPAT()).
  if ((pat1[0] != 'P' || pat1[1] != 'P') &&
      (pat2[0] != 'P' || pat2[1] != 'P')) {
    outType = 0xFF;
    return -1;
  }

  uint32_t usageCount1 = toUint32(pat1 + 4);
  uint32_t usageCount2 = toUint32(pat2 + 4);
  uint8_t* activePat = (usageCount1 > usageCount2) ? pat1 : pat2;

  // PAT entry layout (4 bytes): [pageNumHigh][typeCode][pageNumLow][pageNumMid]
  uint8_t* entry = activePat + (logicalPage * 4) + 4;
  outType = entry[1];  // type byte is at position 1 in the 4-byte entry

  const uint64_t fileOffset = toFileOffset(patEntryPage(entry));
  // type 0 is an unallocated entry
  if (outType == 0 || fileOffset + pageLength > fileLength) {
    return -1;
  }

  return static_cast<int32_t>(fileOffset);
}

uint32_t BtrieveDatabase::patEntryPage(const uint8_t* entry) const {
  const uint32_t withoutHigh = (entry[3] << 8) | entry[2];
  const uint32_t withHigh = (entry[0] << 16) | withoutHigh;
  return toFileOffset(withHigh) + pageLength <= fileLength ? withHigh
                                                           : withoutHigh;
}

// Btrieve 6.x, growing a file past 30 PAT pairs, leaves this many bytes ahead
// of PAT pair 31 whatever the page length, so with a page length that doesn't
// divide it every page from there on is off the page grid. Novell's "NetWare
// 4.11: Btrieve Installation and Operation" (100-003597-001 A, 1999), p. 261,
// "Estimating File Size" step 9: "Add an additional 4,096 bytes to the size of
// the file if the file uses more than 30 PAT pages. Btrieve uses these
// additional bytes internally." In files Btrieve 6.15 grew, the gap comes
// after 30 PAT pairs, not pages, and there is no second one through 72 pairs.
static constexpr uint32_t kGapBeforePAT31 = 4096;

// Page lengths are multiples of this, so a stray page or a gap is too.
static constexpr uint32_t kPageLengthUnit = 512;

void BtrieveDatabase::locatePATs(FILE* f) {
  const uint64_t regionLength =
      static_cast<uint64_t>(pageLength / 4u) * pageLength;

  // true if a PAT pair carrying sequence number n starts at offset
  auto isPATPair = [&](uint64_t offset, uint32_t n) {
    if (offset + 2u * pageLength > fileLength) {
      return false;
    }
    for (uint64_t page = offset; page < offset + 2u * pageLength;
         page += pageLength) {
      uint8_t header[4];
      fseek_s(f, static_cast<long>(page), SEEK_SET);
      fread_s(header, sizeof(header), f);
      if (header[0] != 'P' || header[1] != 'P' || toUint16(header + 2) != n) {
        return false;
      }
    }
    return true;
  };

  // where PAT pair n is, looking no earlier than expected; 0 if not found (no
  // PAT pair can start at 0, the FCR's place)
  auto findPATPair = [&](uint64_t expected, uint32_t n) -> uint64_t {
    if (isPATPair(expected, n)) {
      return expected;
    }
    if (n == 31 && isPATPair(expected + kGapBeforePAT31, n)) {
      return expected + kGapBeforePAT31;
    }
    // stray pages ahead of the PAT pair, which needn't be pageLength long
    for (uint64_t offset = expected + kPageLengthUnit;
         offset + 2u * pageLength <= fileLength; offset += kPageLengthUnit) {
      if (isPATPair(offset, n)) {
        return offset;
      }
    }
    return 0;
  };

  // Every PAT pair on disk, not only those the FCR's page count accounts for:
  // shadow copies of pages can sit in physical regions past them, headed by
  // PAT pairs of their own.
  patOffsets.clear();
  uint64_t expected = 2u * pageLength;
  for (uint32_t n = 1; expected + 2u * pageLength <= fileLength; ++n) {
    const uint64_t offset = findPATPair(expected, n);
    if (offset == 0) {
      break;
    }
    patOffsets.push_back(static_cast<uint32_t>(offset));
    expected = offset + regionLength;
  }
}

uint64_t BtrieveDatabase::toFileOffset(uint32_t physicalPage) const {
  const uint32_t pagesPerRegion = pageLength / 4u;
  const uint64_t offset = static_cast<uint64_t>(physicalPage) * pageLength;
  if (physicalPage < 2 || patOffsets.empty()) {
    return offset;
  }
  const size_t region = std::min<size_t>((physicalPage - 2) / pagesPerRegion,
                                         patOffsets.size() - 1);
  // where the region's PAT pair would be with nothing ahead of it;
  // locatePATs never looks earlier than that, so the shift isn't negative
  const uint64_t unshifted =
      (2u + static_cast<uint64_t>(region) * pagesPerRegion) * pageLength;
  return offset + (patOffsets[region] - unshifted);
}

// Btrieve 6 never edits a page in place: it writes the new version to a free
// physical page and repoints the PAT, leaving the old copy behind. Every page
// header starts with the logical page number it holds, in the same
// [high][type][low][mid] layout as a PAT entry, followed by a usage count that
// increases with each rewrite.
//
// Following the PAT to each logical page loses records in real files, so take
// every data and variable page's own header at its word and keep the newest
// copy of each logical page, then use the PAT only to drop logical pages it no
// longer has allocated.
void BtrieveDatabase::buildV6PageMap(FILE* f) {
  v6Pages.clear();

  const uint64_t regionLength =
      static_cast<uint64_t>(pageLength / 4u) * pageLength;
  uint8_t header[6];
  // Each PAT pair heads a region of pageLength / 4 pages, read from where the
  // pair is, since stray pages or Btrieve's gap before PAT 31 can move it off
  // the page grid. The last region runs to the end of the file. Pages
  // 0 and 1, the FCR pair, are in no region.
  for (size_t region = 0; region < patOffsets.size(); ++region) {
    const uint64_t regionEnd =
        region + 1 < patOffsets.size()
            ? std::min<uint64_t>(patOffsets[region] + regionLength, fileLength)
            : fileLength;
    for (uint64_t offset = patOffsets[region]; offset + pageLength <= regionEnd;
         offset += pageLength) {
      fseek_s(f, static_cast<long>(offset), SEEK_SET);
      fread_s(header, sizeof(header), f);

      const uint8_t type = header[1];
      if ((header[0] == 'P' && header[1] == 'P') ||
          (type != 'D' && type != 'V')) {
        continue;
      }

      const uint32_t logicalPage =
          (header[0] << 16) | (header[3] << 8) | header[2];
      const uint16_t usageCount = toUint16(header + 4) & 0x7FFF;
      const V6Page page{static_cast<uint32_t>(offset), type, usageCount};

      auto [it, inserted] = v6Pages.try_emplace(logicalPage, page);
      // Highest usage count wins. Not a wrap-aware comparison: a page's first
      // copy can sit at 0 next to a live copy tens of thousands of writes
      // ahead, which wrap-aware ordering would mistake for the newer one.
      if (!inserted && usageCount > it->second.usageCount) {
        it->second = page;
      }
    }
  }

  // A page's last copy can outlive the logical page itself (freed pages, and
  // stray pages whose bytes merely look like a header), so keep only logical
  // pages the PAT still has allocated.
  std::unordered_set<uint32_t> allocated;
  const uint32_t entriesPerPAT = (pageLength / 4u) - 2u;
  std::vector<uint8_t> pat(pageLength * 2);
  for (size_t n = 0; n < patOffsets.size(); ++n) {
    fseek_s(f, patOffsets[n], SEEK_SET);
    fread_s(pat.data(), pat.size(), f);
    const uint8_t* pat1 = pat.data();
    const uint8_t* pat2 = pat1 + pageLength;
    const uint8_t* activePat =
        toUint32(pat1 + 4) > toUint32(pat2 + 4) ? pat1 : pat2;

    for (uint32_t slot = 0; slot < entriesPerPAT; ++slot) {
      // type 0 is an unallocated entry
      if (activePat[8 + slot * 4 + 1] != 0) {
        allocated.insert(static_cast<uint32_t>(n) * entriesPerPAT + slot + 1);
      }
    }
  }

  for (auto it = v6Pages.begin(); it != v6Pages.end();) {
    it = allocated.count(it->first) ? std::next(it) : v6Pages.erase(it);
  }
}

}  // namespace btrieve
