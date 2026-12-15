#ifndef __BTRIEVE_DRIVER_H_
#define __BTRIEVE_DRIVER_H_

#include <filesystem>
#include <memory>
#include <optional>
#include <string>

#include "ErrorCode.h"
#include "OpenMode.h"
#include "OperationCode.h"
#include "Record.h"
#include "SqlDatabase.h"
#include "Text.h"

namespace btrieve {
// Where the original Btrieve file is backed up when converted in place:
// <filename>.<ext>.btrieve (e.g. USERS.DAT -> USERS.DAT.btrieve).
std::filesystem::path backupPathFor(const std::filesystem::path &btrieveFile);

// Implements the Btrieve Driver functionality, e.g. querying and iterating
// through records.
class BtrieveDriver {
 public:
  struct ConversionInfo {
    std::filesystem::path backupPath;
    unsigned int recordCount = 0;
    std::string warning;
  };

  explicit BtrieveDriver(std::unique_ptr<SqlDatabase> sqlDatabase_)
      : sqlDatabase(std::move(sqlDatabase_)) {}

  BtrieveDriver(BtrieveDriver &&driver)
      : sqlDatabase(std::move(driver.sqlDatabase)),
        previousQuery(std::move(driver.previousQuery)),
        openedFilename(std::move(driver.openedFilename)),
        lastConversion(std::move(driver.lastConversion)),
        activeCursor(std::move(driver.activeCursor)) {}

  ~BtrieveDriver();

  BtrieveError open(const wchar_t *fileName,
                    OpenMode openMode = OpenMode::Normal);

  // Closes an opened database.
  void close();

  unsigned int getRecordLength() const {
    return sqlDatabase->getRecordLength();
  }

  unsigned int getRecordCount() const { return sqlDatabase->getRecordCount(); }

  unsigned int getUniqueKeyCount(const Key &key) const {
    return sqlDatabase->getUniqueKeyCount(key);
  }

  bool isVariableLengthRecords() const {
    return sqlDatabase->isVariableLengthRecords();
  }

  const std::vector<Key> &getKeys() const { return sqlDatabase->getKeys(); }

  unsigned int getPosition() const { return sqlDatabase->getPosition(); }

  void setPosition(unsigned int position) {
    return sqlDatabase->setPosition(position);
  }

  bool hasCurrentRecord() const { return sqlDatabase->hasCurrentRecord(); }

  std::pair<bool, Record> getRecord() { return getRecord(getPosition()); }

  std::pair<bool, Record> getRecord(unsigned int position) {
    return sqlDatabase->getRecord(position);
  }

  bool deleteAll() { return sqlDatabase->deleteAll(); }

  std::pair<BtrieveError, unsigned int> insertRecord(
      std::basic_string_view<uint8_t> record) {
    return sqlDatabase->insertRecord(record);
  }

  BtrieveError updateRecord(unsigned int id,
                            std::basic_string_view<uint8_t> record) {
    return sqlDatabase->updateRecord(id, record);
  }

  BtrieveError performOperation(int keyNumber,
                                std::basic_string_view<uint8_t> key,
                                OperationCode operationCode);

  BtrieveError logicalCurrencySeek(int keyNumber, unsigned int position) {
    BtrieveError ret;

    previousQuery = sqlDatabase->logicalCurrencySeek(keyNumber, position, ret);

    return ret;
  }

  // Forgets the logical position, so Get Next/Previous fail until a Get
  // establishes a new one.
  void clearLogicalCurrency() { previousQuery.reset(); }

  std::basic_string<wchar_t> getOpenedFilename() { return openedFilename; }

  // Set by open() when an existing Btrieve file was converted in place.
  const std::optional<ConversionInfo> &getLastConversion() const {
    return lastConversion;
  }

  std::optional<OwnerInfo> getOwner() { return sqlDatabase->getOwner(); }

  void setOwner(const std::optional<OwnerInfo> &owner) {
    sqlDatabase->setOwner(owner);
  }

  void beginTransaction() { sqlDatabase->beginTransaction(); }

  void commitTransaction() { sqlDatabase->commitTransaction(); }

  void rollbackTransaction() {
    previousQuery.reset();
    sqlDatabase->rollbackTransaction();
  }

  // Btrieve keeps a position, current record and key path per open handle,
  // not per file. Handles on the same file share one driver, so each handle
  // owns a Cursor and activates it before every operation: the driver saves
  // the previous handle's state into its Cursor and puts this one's in place.
  struct Cursor {
    unsigned int position = 0;
    bool currentRecord = false;
    std::unique_ptr<Query> query;
  };

  void activate(const std::shared_ptr<Cursor> &cursor) {
    // a closed handle's Cursor is gone, so its state is simply dropped
    std::shared_ptr<Cursor> active = activeCursor.lock();
    if (active == cursor) {
      return;
    }
    if (active != nullptr) {
      active->position = sqlDatabase->getPosition();
      active->currentRecord = sqlDatabase->hasCurrentRecord();
      active->query = std::move(previousQuery);
    }
    sqlDatabase->setPosition(cursor != nullptr ? cursor->position : 0);
    if (cursor == nullptr || !cursor->currentRecord) {
      sqlDatabase->clearCurrentRecord();
    }
    previousQuery =
        cursor != nullptr ? std::move(cursor->query) : std::unique_ptr<Query>();
    activeCursor = cursor;
  }

 private:
  BtrieveError convertInPlace(const wchar_t *fileName, OpenMode openMode);

  std::unique_ptr<SqlDatabase> sqlDatabase;
  std::unique_ptr<Query> previousQuery;
  std::basic_string<wchar_t> openedFilename;
  std::optional<ConversionInfo> lastConversion;
  // Not owned: each handle owns its Cursor, which may be closed at any time.
  std::weak_ptr<Cursor> activeCursor;
};
}  // namespace btrieve
#endif
