#include "BtrieveDriver.h"

#include <sys/stat.h>
#include <sys/types.h>

#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <string>

#include "BtrieveDatabase.h"
#ifdef _WIN32
#include <io.h>
#include <stdio.h>
#define WIN32_LEAN_AND_MEAN  // Exclude rarely-used stuff from Windows headers
#include <windows.h>
#else
#include <unistd.h>
#endif

namespace btrieve {
BtrieveDriver::~BtrieveDriver() { close(); }

static inline bool fileExists(const wchar_t *filename) {
#ifdef WIN32
  return GetFileAttributes(filename) != INVALID_FILE_ATTRIBUTES;
#else
  struct stat stbuf;
  return stat(toStdString(filename).c_str(), &stbuf) == 0;
#endif
}

std::filesystem::path backupPathFor(const std::filesystem::path &btrieveFile) {
  std::filesystem::path backup = btrieveFile;
  backup += L".btrieve";
  return backup;
}

static bool isSqliteFile(const std::filesystem::path &path) {
  static constexpr char kSqliteMagic[16] = "SQLite format 3";
  std::ifstream file(path, std::ios::binary);
  if (!file) {
    return false;
  }
  char header[sizeof(kSqliteMagic)];
  file.read(header, sizeof(header));
  return file.gcount() == sizeof(header) &&
         memcmp(header, kSqliteMagic, sizeof(kSqliteMagic)) == 0;
}

static void removeWalFiles(const std::filesystem::path &database) {
  std::error_code ec;
  for (const wchar_t *suffix : {L"-wal", L"-shm"}) {
    std::filesystem::path sidecar = database;
    sidecar += suffix;
    std::filesystem::remove(sidecar, ec);
  }
}

static void removeFileAndWal(const std::filesystem::path &database) {
  std::error_code ec;
  std::filesystem::remove(database, ec);
  removeWalFiles(database);
}

static std::filesystem::path tempPathFor(const std::filesystem::path &srcPath) {
  std::filesystem::path tmp = srcPath;
  tmp += L".sqlite.tmp";
  std::error_code ec;
  for (int i = 2; std::filesystem::exists(tmp, ec); ++i) {
    tmp = srcPath;
    tmp += L".sqlite." + std::to_wstring(i) + L".tmp";
  }
  return tmp;
}

static bool moveReplacing(const std::filesystem::path &from,
                          const std::filesystem::path &to) {
#ifdef _WIN32
  const DWORD attrs = GetFileAttributesW(to.c_str());
  if (attrs != INVALID_FILE_ATTRIBUTES && (attrs & FILE_ATTRIBUTE_READONLY)) {
    SetFileAttributesW(to.c_str(), attrs & ~FILE_ATTRIBUTE_READONLY);
  }
  return MoveFileExW(from.c_str(), to.c_str(), MOVEFILE_REPLACE_EXISTING) != 0;
#else
  std::error_code ec;
  std::filesystem::rename(from, to, ec);
  return !ec;
#endif
}

BtrieveError BtrieveDriver::open(const wchar_t *fileName, OpenMode openMode) {
  openedFilename = fileName;
  lastConversion.reset();

  if (!fileExists(fileName)) {
    return BtrieveError::FileNotFound;
  }

  BtrieveError error;
  if (isSqliteFile(fileName)) {
    error = sqlDatabase->open(fileName, openMode);
  } else {
    error = convertInPlace(fileName, openMode);
  }

  if (error == BtrieveError::Success) {
    // No record is current after Open, and the physical next record is the
    // first one, so Step Next returns it. Update, Delete and Get Position
    // fail until a record is read.
    sqlDatabase->setPosition(0);
    sqlDatabase->clearCurrentRecord();
  }

  return error;
}

BtrieveError BtrieveDriver::convertInPlace(const wchar_t *fileName,
                                           OpenMode openMode) {
  const std::filesystem::path srcPath(fileName);
  const std::filesystem::path backupPath = backupPathFor(srcPath);
  const std::filesystem::path tmpPath = tempPathFor(srcPath);
  const std::wstring tmpPathWide = toWideString(tmpPath);

  BtrieveDatabase btrieveDatabase;
  std::unique_ptr<RecordLoader> recordLoader;
  bool createdTemp = false;
  BtrieveError error;

  try {
    error = btrieveDatabase.parseDatabase(
        fileName,
        [this, &tmpPathWide, &btrieveDatabase, &recordLoader, &createdTemp]() {
          createdTemp = true;
          recordLoader =
              sqlDatabase->create(tmpPathWide.c_str(), btrieveDatabase);
          return true;
        },
        [&recordLoader](const std::basic_string_view<uint8_t> record) {
          return recordLoader->onRecordLoaded(record);
        },
        [&recordLoader]() { recordLoader->onRecordsComplete(); });
  } catch (...) {
    recordLoader.reset();
    sqlDatabase->close();
    if (createdTemp) {
      removeFileAndWal(tmpPath);
    }
    throw;
  }

  const unsigned int recordCount =
      error == BtrieveError::Success ? sqlDatabase->getRecordCount() : 0;
  // Release recordLoader (which holds a shared_ptr<sqlite3> and prepared
  // statement) before closing sqlDatabase so sqlite3_close() checkpoints WAL,
  // removes -wal/-shm, and releases the OS file handle on Windows.
  recordLoader.reset();
  sqlDatabase->close();

  if (error != BtrieveError::Success) {
    if (createdTemp) {
      removeFileAndWal(tmpPath);
    }
    return error;
  }

  // Clear any leftover WAL sidecars from a previous SQLite database at srcPath.
  removeWalFiles(srcPath);

  // Move the original Btrieve file aside as <filename>.<ext>.btrieve, then move
  // the newly built SQLite database into its place.
  if (!moveReplacing(srcPath, backupPath)) {
    removeFileAndWal(tmpPath);
    return BtrieveError::IOError;
  }

  if (!moveReplacing(tmpPath, srcPath)) {
    moveReplacing(backupPath, srcPath);
    removeFileAndWal(tmpPath);
    return BtrieveError::IOError;
  }

  error = sqlDatabase->open(fileName, openMode);
  if (error == BtrieveError::Success) {
    lastConversion = ConversionInfo{backupPath, recordCount,
                                    btrieveDatabase.getConversionWarning()};
  }
  return error;
}

void BtrieveDriver::close() {
  if (sqlDatabase) {
    sqlDatabase->close();
    // release ownership and delete
    sqlDatabase.reset(nullptr);
  }
}

BtrieveError BtrieveDriver::performOperation(
    int keyNumber, std::basic_string_view<uint8_t> keyData,
    OperationCode operationCode) {
  // record locks are not supported, so a lock bias (+100..+400) is ignored
  if (operationCode >= 100 && operationCode < 500) {
    operationCode = static_cast<OperationCode>(operationCode % 100);
  }

  switch (operationCode) {
    case OperationCode::Delete:
      return sqlDatabase->deleteRecord();
      /* lock biases, which we don't support / care about
      +100 Single wait record lock.
      +200 Single no-wait record lock.
      +300 Multiple wait record lock.
      +400 Multiple no-wait record lock.
      */
    case OperationCode::StepFirst:
    case OperationCode::StepFirst + 100:
    case OperationCode::StepFirst + 200:
    case OperationCode::StepFirst + 300:
    case OperationCode::StepFirst + 400:
      // Step First and Step Last destroy logical currency
      previousQuery.reset();
      return sqlDatabase->stepFirst();
    case OperationCode::StepLast:
    case OperationCode::StepLast + 100:
    case OperationCode::StepLast + 200:
    case OperationCode::StepLast + 300:
    case OperationCode::StepLast + 400:
      previousQuery.reset();
      return sqlDatabase->stepLast();
    case OperationCode::StepNext:
    case OperationCode::StepNext + 100:
    case OperationCode::StepNext + 200:
    case OperationCode::StepNext + 300:
    case OperationCode::StepNext + 400:
    case OperationCode::StepNextExtended:
    case OperationCode::StepNextExtended + 100:
    case OperationCode::StepNextExtended + 200:
    case OperationCode::StepNextExtended + 300:
    case OperationCode::StepNextExtended + 400:
      return sqlDatabase->stepNext();
    case OperationCode::StepPrevious:
    case OperationCode::StepPrevious + 100:
    case OperationCode::StepPrevious + 200:
    case OperationCode::StepPrevious + 300:
    case OperationCode::StepPrevious + 400:
    case OperationCode::StepPreviousExtended:
    case OperationCode::StepPreviousExtended + 100:
    case OperationCode::StepPreviousExtended + 200:
    case OperationCode::StepPreviousExtended + 300:
    case OperationCode::StepPreviousExtended + 400:
      return sqlDatabase->stepPrevious();
    default:
        // fall through
        ;
  }

  if (usesPreviousQuery(operationCode)) {
    if (!previousQuery) {
      return BtrieveError::InvalidPositioning;
    } else if (previousQuery->getKey()->getNumber() != keyNumber) {
      return BtrieveError::DifferentKeyNumber;
    }
  } else {
    // this is a new query
    if (keyNumber < 0 ||
        static_cast<unsigned int>(keyNumber) >= sqlDatabase->getKeys().size()) {
      return BtrieveError::InvalidKeyNumber;
    }

    const Key *key = &(sqlDatabase->getKeys()[keyNumber]);

    // possibly truncate the length of keyData, since some clients just specify
    // the max of 255 when the key is much smaller
    int exceededSize = keyData.size() - key->getLength();
    if (exceededSize > 0) {
      keyData.remove_suffix(exceededSize);
    }

    previousQuery = std::move(
        sqlDatabase->newQuery(sqlDatabase->getPosition(), key, keyData));
  }

  // always using previousQuery from this point onward
  BtrieveError error;
  switch (operationCode) {
    // these operations continue from a set logical position
    case OperationCode::AcquireNext:
    case OperationCode::QueryNext:
      return sqlDatabase->getByKeyNext(previousQuery.get());
    case OperationCode::AcquirePrevious:
    case OperationCode::QueryPrevious:
      return sqlDatabase->getByKeyPrevious(previousQuery.get());
    // the following operations set logical position
    case OperationCode::AcquireFirst:
    case OperationCode::QueryFirst:
      error = sqlDatabase->getByKeyFirst(previousQuery.get());
      break;
    case OperationCode::AcquireLast:
    case OperationCode::QueryLast:
      error = sqlDatabase->getByKeyLast(previousQuery.get());
      break;
    case OperationCode::AcquireEqual:
    case OperationCode::QueryEqual:
      error = sqlDatabase->getByKeyEqual(previousQuery.get());
      break;
    case OperationCode::AcquireGreater:
    case OperationCode::QueryGreater:
      error = sqlDatabase->getByKeyGreater(previousQuery.get());
      break;
    case OperationCode::AcquireGreaterOrEqual:
    case OperationCode::QueryGreaterOrEqual:
      error = sqlDatabase->getByKeyGreaterOrEqual(previousQuery.get());
      break;
    case OperationCode::AcquireLess:
    case OperationCode::QueryLess:
      error = sqlDatabase->getByKeyLess(previousQuery.get());
      break;
    case OperationCode::AcquireLessOrEqual:
    case OperationCode::QueryLessOrEqual:
      error = sqlDatabase->getByKeyLessOrEqual(previousQuery.get());
      break;
    default:
      return BtrieveError::OperationNotAllowed;
  }

  // if we had an error, clear out previousQuery as if it were never set above
  if (error != BtrieveError::Success) {
    previousQuery.reset(nullptr);
  }

  return error;
}

}  // namespace btrieve
