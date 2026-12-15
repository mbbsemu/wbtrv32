#include "BtrieveDriver.h"

#include <stdlib.h>

#include <cstdio>

#include "BtrieveException.h"
#include "SqliteDatabase.h"
#include "gtest/gtest.h"
#ifndef WIN32
#include <dirent.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#else
#define _WIN32_LEAN_AND_MEAN
#include <windows.h>
#endif
#include <sys/types.h>

#include <chrono>
#include <cmath>
#include <filesystem>
#include <fstream>

#include "TestBase.h"

/* Data layout as follows:

sqlite> select * from data_t;
    id          data        key_0       key_1       key_2       key_3
    ----------  ----------  ----------  ----------  ----------  ----------
    1                       Sysop       3444        3444        1
    2                       Sysop       7776        7776        2
    3                       Sysop       1052234073  StringValu  3
    4                       Sysop       -615634567  stringValu  4
*/

using namespace btrieve;

static int sqlite_exec(sqlite3 *db, const char *sql,
                       std::function<void(int, char **, char **)> onData) {
  return sqlite3_exec(
      db, sql,
      [](void *param, int numResults, char **data, char **columns) {
        std::function<void(int, char **, char **)> *onData =
            reinterpret_cast<std::function<void(int, char **, char **)> *>(
                param);
        (*onData)(numResults, data, columns);
        return 0;
      },
      &onData, nullptr);
}

static std::string fromPath(const std::filesystem::path &path) {
#ifdef WIN32
  char ret[MAX_PATH];
  size_t unused;
  wcstombs_s(&unused, ret, path.c_str(), _TRUNCATE);
  return std::string(ret);
#else
  return path.c_str();
#endif
}

class BtrieveDriverTest : public TestBase {};

TEST_F(BtrieveDriverTest, MultithreadMutexingEnabled) {
  ASSERT_NE(sqlite3_threadsafe(), 0);
}

TEST_F(BtrieveDriverTest, LoadsAndConverts) {
  std::string convertedDbPath;
  std::filesystem::path backupPath;
  std::vector<uint8_t> originalBytes;

  {
    std::string acsName;
    std::vector<char> blankACS;
    BtrieveDriver driver(std::make_unique<SqliteDatabase>());

    auto mbbsEmuDat = tempPath->copyToTempPath("assets/MBBSEMU.DAT");
    {
      std::ifstream orig(std::filesystem::path(mbbsEmuDat), std::ios::binary);
      originalBytes.assign(std::istreambuf_iterator<char>(orig),
                           std::istreambuf_iterator<char>());
    }

    ASSERT_EQ(driver.open(mbbsEmuDat.c_str()), BtrieveError::Success);
    ASSERT_TRUE(driver.getLastConversion().has_value());
    EXPECT_EQ(driver.getLastConversion()->recordCount, 4u);
    EXPECT_TRUE(driver.getLastConversion()->warning.empty());

    std::filesystem::path datPath(mbbsEmuDat);
    convertedDbPath = fromPath(datPath);
    backupPath = backupPathFor(datPath);
    EXPECT_EQ(driver.getLastConversion()->backupPath, backupPath);

    std::filesystem::path legacyDbPath = datPath;
    legacyDbPath.replace_extension("db");
    EXPECT_FALSE(std::filesystem::exists(legacyDbPath));
    ASSERT_TRUE(std::filesystem::exists(backupPath));

    {
      std::ifstream backup(backupPath, std::ios::binary);
      std::vector<uint8_t> backupBytes((std::istreambuf_iterator<char>(backup)),
                                       std::istreambuf_iterator<char>());
      EXPECT_EQ(backupBytes, originalBytes);
    }

    EXPECT_EQ(driver.getRecordLength(), 74u);
    EXPECT_FALSE(driver.isVariableLengthRecords());
    EXPECT_EQ(driver.getKeys().size(), 4u);

    EXPECT_FALSE(driver.getKeys()[0].isComposite());
    EXPECT_FALSE(driver.getKeys()[1].isComposite());
    EXPECT_FALSE(driver.getKeys()[2].isComposite());
    EXPECT_FALSE(driver.getKeys()[3].isComposite());

    EXPECT_EQ(driver.getKeys()[0].getPrimarySegment(),
              KeyDefinition(0, 32, 2, KeyDataType::Zstring,
                            Duplicates | UseExtendedDataType, false, 0, 0, 0,
                            acsName, blankACS));

    EXPECT_EQ(driver.getKeys()[1].getPrimarySegment(),
              KeyDefinition(1, 4, 34, KeyDataType::Integer,
                            Modifiable | UseExtendedDataType, false, 0, 0, 0,
                            acsName, blankACS));

    EXPECT_EQ(driver.getKeys()[2].getPrimarySegment(),
              KeyDefinition(2, 32, 38, KeyDataType::Zstring,
                            Duplicates | Modifiable | UseExtendedDataType,
                            false, 0, 0, 0, acsName, blankACS));

    EXPECT_EQ(driver.getKeys()[3].getPrimarySegment(),
              KeyDefinition(3, 4, 70, KeyDataType::AutoInc, UseExtendedDataType,
                            false, 0, 0, 0, acsName, blankACS));
  }

  // database should be closed now, open manually via sqlite methods to query
  // for correctness
  sqlite3 *db;
  ASSERT_EQ(sqlite3_open_v2(convertedDbPath.c_str(), &db, SQLITE_OPEN_READONLY,
                            nullptr),
            SQLITE_OK);

  ASSERT_EQ(sqlite_exec(db, "SELECT version FROM metadata_t",
                        [](int numResults, char **data, char **columns) {
                          ASSERT_EQ(numResults, 1);
                          ASSERT_STREQ(data[0], "4");
                        }),
            SQLITE_OK);

  static const char *EXPECTED_METADATA_T_SQL =
      "CREATE TABLE "
      "metadata_t(record_length INTEGER NOT NULL, physical_record_length "
      "INTEGER "
      "NOT NULL, page_length INTEGER NOT NULL, variable_length_records INTEGER "
      "NOT "
      "NULL, version INTEGER NOT NULL)";

  ASSERT_EQ(
      sqlite_exec(db, "SELECT sql FROM sqlite_master WHERE name = 'metadata_t'",
                  [](int numResults, char **data, char **columns) {
                    ASSERT_EQ(numResults, 1);
                    ASSERT_STREQ(data[0], EXPECTED_METADATA_T_SQL);
                  }),
      SQLITE_OK);

  static const char *EXPECTED_KEYS_T_SQL =
      "CREATE TABLE keys_t(id "
      "INTEGER PRIMARY KEY, number INTEGER NOT NULL, segment INTEGER NOT "
      "NULL, attributes INTEGER NOT NULL, data_type INTEGER NOT NULL, offset "
      "INTEGER NOT NULL, length INTEGER NOT NULL, null_value INTEGER NOT "
      "NULL, acs_name STRING, acs BLOB, UNIQUE(number, segment))";

  ASSERT_EQ(
      sqlite_exec(db, "SELECT sql FROM sqlite_master WHERE name = 'keys_t'",
                  [](int numResults, char **data, char **columns) {
                    ASSERT_EQ(numResults, 1);
                    ASSERT_STREQ(data[0], EXPECTED_KEYS_T_SQL);
                  }),
      SQLITE_OK);

  static const char *EXPECTED_DATA_T_SQL =
      "CREATE TABLE data_t(id INTEGER PRIMARY KEY, "
      "data BLOB NOT NULL, key_0 TEXT, key_1 INTEGER NOT NULL UNIQUE, key_2 "
      "TEXT, key_3 INTEGER NOT NULL UNIQUE)";

  ASSERT_EQ(
      sqlite_exec(db, "SELECT sql FROM sqlite_master WHERE name = 'data_t'",
                  [](int numResults, char **data, char **columns) {
                    ASSERT_EQ(numResults, 1);
                    ASSERT_STREQ(data[0], EXPECTED_DATA_T_SQL);
                  }),
      SQLITE_OK);

  static const char *EXPECTED_TRIGGERS_SQL =
      "CREATE TRIGGER non_modifiable "
      "BEFORE UPDATE ON data_t BEGIN SELECT CASE WHEN NEW.key_0 IS NOT "
      "OLD.key_0 THEN RAISE (ABORT,'You modified a non-modifiable key_0!') "
      "WHEN NEW.key_3 IS NOT OLD.key_3 THEN RAISE (ABORT,'You modified a "
      "non-modifiable key_3!') END; END";

  bool foundTrigger = false;
  ASSERT_EQ(
      sqlite_exec(db,
                  "SELECT name, tbl_name, sql FROM sqlite_master WHERE "
                  "type = 'trigger'",
                  [&foundTrigger](int numResults, char **data, char **columns) {
                    foundTrigger = true;
                    ASSERT_EQ(numResults, 3);
                    ASSERT_STREQ(data[0], "non_modifiable");
                    ASSERT_STREQ(data[1], "data_t");
                    ASSERT_STREQ(data[2], EXPECTED_TRIGGERS_SQL);
                  }),
      SQLITE_OK);
  ASSERT_TRUE(foundTrigger);

  int recordCount = 0;
  ASSERT_EQ(
      sqlite_exec(db, "SELECT * FROM data_t",
                  [&recordCount](int numResults, char **data, char **columns) {
                    char index[32];
                    snprintf(index, sizeof(index), "%d", ++recordCount);

                    ASSERT_STREQ(data[0], index);
                  }),
      SQLITE_OK);

  ASSERT_EQ(recordCount, 4);

  ASSERT_EQ(sqlite3_close(db), SQLITE_OK);
}

TEST_F(BtrieveDriverTest, LoadsPreexistingSqliteDatabase) {
  std::string acsName;
  std::vector<char> blankACS;
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  EXPECT_EQ(driver.getRecordLength(), 74u);
  EXPECT_FALSE(driver.isVariableLengthRecords());
  EXPECT_EQ(driver.getKeys().size(), 4u);

  EXPECT_FALSE(driver.getKeys()[0].isComposite());
  EXPECT_FALSE(driver.getKeys()[1].isComposite());
  EXPECT_FALSE(driver.getKeys()[2].isComposite());
  EXPECT_FALSE(driver.getKeys()[3].isComposite());

  EXPECT_EQ(driver.getKeys()[0].getPrimarySegment(),
            KeyDefinition(0, 32, 2, KeyDataType::Zstring,
                          Duplicates | UseExtendedDataType, false, 0, 0, 0,
                          acsName, blankACS));

  EXPECT_EQ(driver.getKeys()[1].getPrimarySegment(),
            KeyDefinition(1, 4, 34, KeyDataType::Integer,
                          Modifiable | UseExtendedDataType, false, 0, 0, 0,
                          acsName, blankACS));

  EXPECT_EQ(driver.getKeys()[2].getPrimarySegment(),
            KeyDefinition(2, 32, 38, KeyDataType::Zstring,
                          Duplicates | Modifiable | UseExtendedDataType, false,
                          0, 0, 0, acsName, blankACS));

  EXPECT_EQ(driver.getKeys()[3].getPrimarySegment(),
            KeyDefinition(3, 4, 70, KeyDataType::AutoInc, UseExtendedDataType,
                          false, 0, 0, 0, acsName, blankACS));
}

// Fields of packed structs can be misaligned, so they're compared and stored
// as copies (+field): gtest and std::vector take const T&, and binding a
// reference to a misaligned field is undefined behaviour.
#pragma pack(push, 1)
typedef struct _tagMBBSEmuRecordStruct {
  uint16_t header;
  char key0[32];
  int32_t key1;
  char key2[32];
  uint32_t key3;
} MBBSEmuRecordStruct;
#pragma pack(pop)

static_assert(sizeof(MBBSEmuRecordStruct) == 74);

TEST_F(BtrieveDriverTest, StepNext) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepFirst),
            BtrieveError::Success);

  ASSERT_EQ(driver.getPosition(), 1u);
  std::pair<bool, Record> data(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            3444);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepNext),
            BtrieveError::Success);

  ASSERT_EQ(driver.getPosition(), 2u);
  data = std::move(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            7776);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepNext),
            BtrieveError::Success);

  ASSERT_EQ(driver.getPosition(), 3u);
  data = std::move(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            1052234073);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepNext),
            BtrieveError::Success);

  ASSERT_EQ(driver.getPosition(), 4u);
  data = std::move(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            -615634567);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepNext),
            BtrieveError::EndOfFile);

  ASSERT_EQ(driver.getPosition(), 4u);
}

TEST_F(BtrieveDriverTest, StepPrevious) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepLast),
            BtrieveError::Success);

  ASSERT_EQ(driver.getPosition(), 4u);
  std::pair<bool, Record> data(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            -615634567);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepPrevious),
            BtrieveError::Success);

  ASSERT_EQ(driver.getPosition(), 3u);
  data = std::move(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            1052234073);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepPrevious),
            BtrieveError::Success);

  ASSERT_EQ(driver.getPosition(), 2u);
  data = std::move(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            7776);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepPrevious),
            BtrieveError::Success);

  ASSERT_EQ(driver.getPosition(), 1u);
  data = std::move(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            3444);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepPrevious),
            BtrieveError::EndOfFile);

  ASSERT_EQ(driver.getPosition(), 1u);
}

TEST_F(BtrieveDriverTest, RandomAccess) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  std::pair<bool, Record> data(driver.getRecord(4));
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  auto dbValue = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  EXPECT_STREQ(dbValue->key0, "Sysop");
  EXPECT_EQ(+dbValue->key1, -615634567);
  EXPECT_STREQ(dbValue->key2, "stringValue");
  EXPECT_EQ(+dbValue->key3, 4u);

  data = driver.getRecord(3);
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            1052234073);

  data = driver.getRecord(2);
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            7776);

  data = driver.getRecord(1);
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            3444);
}

TEST_F(BtrieveDriverTest, RandomInvalidAccess) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  std::pair<bool, Record> data(driver.getRecord(5));
  ASSERT_FALSE(data.first);
  ASSERT_EQ(data.second.getData().size(), 0u);

  data = driver.getRecord(0);
  ASSERT_FALSE(data.first);
  ASSERT_EQ(data.second.getData().size(), 0u);

  driver.setPosition(5);
  data = driver.getRecord();
  ASSERT_FALSE(data.first);
  ASSERT_EQ(data.second.getData().size(), 0u);

  driver.setPosition(0);
  data = driver.getRecord();
  ASSERT_FALSE(data.first);
  ASSERT_EQ(data.second.getData().size(), 0u);
}

TEST_F(BtrieveDriverTest, GetRecordCount) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  ASSERT_EQ(driver.getRecordCount(), 4u);
}

static std::vector<uint8_t> readAllBytes(const std::filesystem::path &path) {
  std::ifstream file(path, std::ios::binary);
  return std::vector<uint8_t>(std::istreambuf_iterator<char>(file),
                              std::istreambuf_iterator<char>());
}

// Once a .DAT has been converted in place, reopening it detects the SQLite
// header directly, keeps live changes, and leaves the .btrieve backup alone.
TEST_F(BtrieveDriverTest, ReopeningConvertedDatUsesSqliteAndLeavesBackupAlone) {
  auto mbbsEmuDat = tempPath->copyToTempPath("assets/MBBSEMU.DAT");
  const auto originalBytes = readAllBytes(mbbsEmuDat);
  const auto backup = backupPathFor(mbbsEmuDat);

  {
    BtrieveDriver driver(std::make_unique<SqliteDatabase>());
    ASSERT_EQ(driver.open(mbbsEmuDat.c_str()), BtrieveError::Success);
    ASSERT_TRUE(driver.getLastConversion().has_value());
    ASSERT_EQ(driver.getRecordCount(), 4u);

    // Live data now differs from the original Btrieve file.
    ASSERT_EQ(driver.deleteAll(), BtrieveError::Success);
    ASSERT_EQ(driver.getRecordCount(), 0u);
  }

  ASSERT_TRUE(std::filesystem::exists(backup));
  EXPECT_EQ(readAllBytes(backup), originalBytes);

  std::filesystem::last_write_time(
      mbbsEmuDat, std::filesystem::file_time_type::clock::now() +
                      std::chrono::hours(1));

  BtrieveDriver driver(std::make_unique<SqliteDatabase>());
  ASSERT_EQ(driver.open(mbbsEmuDat.c_str()), BtrieveError::Success);
  EXPECT_FALSE(driver.getLastConversion().has_value());
  EXPECT_EQ(driver.getRecordCount(), 0u);
  EXPECT_EQ(readAllBytes(backup), originalBytes);
}

// Replacing a converted SQLite .DAT with a different Btrieve file (e.g., v6
// MBMGEPLT.DAT from a module upgrade or restore) converts the new file in
// place and overwrites <filename>.<ext>.btrieve with the new Btrieve backup.
TEST_F(BtrieveDriverTest, ReplacedWithDifferentBtrieveDatReconvertsInPlace) {
  auto datPath = tempPath->copyToTempPath("assets/MBBSEMU.DAT");
  const auto backup = backupPathFor(datPath);

  {
    BtrieveDriver driver(std::make_unique<SqliteDatabase>());
    ASSERT_EQ(driver.open(datPath.c_str()), BtrieveError::Success);
    ASSERT_EQ(driver.deleteAll(), BtrieveError::Success);
  }
  ASSERT_TRUE(std::filesystem::exists(backup));

  auto other = tempPath->copyToTempPath("assets/MBMGEPLT.DAT");
  const auto otherBytes = readAllBytes(other);
  std::filesystem::copy_file(other, datPath,
                             std::filesystem::copy_options::overwrite_existing);
  std::filesystem::remove(other);

  {
    BtrieveDriver driver(std::make_unique<SqliteDatabase>());
    ASSERT_EQ(driver.open(datPath.c_str()), BtrieveError::Success);
    ASSERT_TRUE(driver.getLastConversion().has_value());
    EXPECT_EQ(driver.getLastConversion()->recordCount, 22u);
    EXPECT_EQ(driver.getRecordCount(), 22u);
  }
  EXPECT_EQ(readAllBytes(backup), otherBytes);

  // Opening again detects SQLite and keeps live changes.
  {
    BtrieveDriver driver(std::make_unique<SqliteDatabase>());
    ASSERT_EQ(driver.open(datPath.c_str()), BtrieveError::Success);
    EXPECT_FALSE(driver.getLastConversion().has_value());
    ASSERT_EQ(driver.deleteAll(), BtrieveError::Success);
  }
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());
  ASSERT_EQ(driver.open(datPath.c_str()), BtrieveError::Success);
  EXPECT_FALSE(driver.getLastConversion().has_value());
  EXPECT_EQ(driver.getRecordCount(), 0u);
  EXPECT_EQ(readAllBytes(backup), otherBytes);
}

// Non-Btrieve, corrupt, or short/empty files are rejected without modifying
// the file or creating a .btrieve backup or leftover temp files.
TEST_F(BtrieveDriverTest, NonBtrieveAndShortFilesLeftUntouched) {
  for (const auto &[name, content] :
       std::vector<std::pair<const char *, std::string>>{
           {"JUNK.DAT", std::string(4096, 'x')},
           {"EMPTY.DAT", std::string()},
           {"SHORT.DAT", "hello world"}}) {
    std::filesystem::path path(tempPath->getTempPath());
    path /= name;
    {
      std::ofstream out(path, std::ios::binary | std::ios::trunc);
      out.write(content.data(), static_cast<std::streamsize>(content.size()));
    }

    BtrieveDriver driver(std::make_unique<SqliteDatabase>());
    try {
      BtrieveError err = driver.open(toWideString(path).c_str());
      EXPECT_EQ(err, BtrieveError::NotBtrieveFile) << name;
    } catch (const BtrieveException &ex) {
      EXPECT_EQ(ex.getError(), BtrieveError::NotBtrieveFile) << name;
    }
    EXPECT_FALSE(driver.getLastConversion().has_value());
    EXPECT_FALSE(std::filesystem::exists(backupPathFor(path))) << name;
    std::filesystem::path tmp = path;
    tmp += ".sqlite.tmp";
    EXPECT_FALSE(std::filesystem::exists(tmp)) << name;
    EXPECT_EQ(readAllBytes(path),
              std::vector<uint8_t>(content.begin(), content.end()))
        << name;
  }
}

TEST_F(BtrieveDriverTest, MissingFileReturnsFileNotFound) {
  std::filesystem::path path(tempPath->getTempPath());
  path /= "DOESNOTEXIST.DAT";

  BtrieveDriver driver(std::make_unique<SqliteDatabase>());
  EXPECT_EQ(driver.open(toWideString(path).c_str()),
            BtrieveError::FileNotFound);
  EXPECT_FALSE(std::filesystem::exists(path));
  EXPECT_FALSE(std::filesystem::exists(backupPathFor(path)));
}

TEST_F(BtrieveDriverTest, ReadOnlyOpenConvertsBtrieveInPlaceAndEnforcesReadOnly) {
  auto datPath = tempPath->copyToTempPath("assets/MBBSEMU.DAT");
  const auto originalBytes = readAllBytes(datPath);

  BtrieveDriver driver(std::make_unique<SqliteDatabase>());
  ASSERT_EQ(driver.open(datPath.c_str(), OpenMode::ReadOnly),
            BtrieveError::Success);
  ASSERT_TRUE(driver.getLastConversion().has_value());
  EXPECT_EQ(driver.getRecordCount(), 4u);
  EXPECT_EQ(readAllBytes(backupPathFor(datPath)), originalBytes);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepFirst),
            BtrieveError::Success);
  EXPECT_NE(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::Delete),
            BtrieveError::Success);
  EXPECT_EQ(driver.getRecordCount(), 4u);
}

TEST_F(BtrieveDriverTest, PreexistingSqliteFileCreatesNoBackup) {
  auto dbPath = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());
  ASSERT_EQ(driver.open(dbPath.c_str()), BtrieveError::Success);
  EXPECT_FALSE(driver.getLastConversion().has_value());
  EXPECT_FALSE(std::filesystem::exists(backupPathFor(dbPath)));
  EXPECT_EQ(driver.getRecordCount(), 4u);
}

TEST_F(BtrieveDriverTest, DeleteAll) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  ASSERT_EQ(driver.getRecordCount(), 4u);

  ASSERT_EQ(driver.deleteAll(), BtrieveError::Success);

  ASSERT_EQ(driver.getRecordCount(), 0u);
  ASSERT_EQ(driver.getPosition(), 0u);
}

#ifdef WIN32
#define PATH_SEPARATOR "\\"
#else
#define PATH_SEPARATOR "/"
#endif

TEST_F(BtrieveDriverTest, Delete) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb =
      tempPath->copyToTempPath("assets" PATH_SEPARATOR "MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  driver.setPosition(2);

  ASSERT_EQ(driver.getRecordCount(), 4u);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::Delete),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(driver.getRecordCount(), 3u);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::Delete),
            BtrieveError::InvalidPositioning);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(driver.getRecordCount(), 3u);

  ASSERT_FALSE(driver.getRecord().first);
}

TEST_F(BtrieveDriverTest, RecordDeleteOneIteration) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  driver.setPosition(2);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::Delete),
            BtrieveError::Success);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepFirst),
            BtrieveError::Success);

  ASSERT_EQ(driver.getPosition(), 1u);
  std::pair<bool, Record> data(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            3444);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepNext),
            BtrieveError::Success);

  ASSERT_EQ(driver.getPosition(), 3u);
  data = std::move(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            1052234073);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepNext),
            BtrieveError::Success);

  ASSERT_EQ(driver.getPosition(), 4u);
  data = std::move(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  EXPECT_EQ(+reinterpret_cast<const MBBSEmuRecordStruct *>(
                data.second.getData().data())
                ->key1,
            -615634567);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepNext),
            BtrieveError::EndOfFile);

  ASSERT_EQ(driver.getPosition(), 4u);
}

TEST_F(BtrieveDriverTest, InsertionTest) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  MBBSEmuRecordStruct record;
  memset(&record, 0, sizeof(record));
  strcpy(record.key0, "Paladine");
  record.key1 = 31337;
  strcpy(record.key2, "In orbe terrarum, optimus sum");

  ASSERT_EQ(driver.insertRecord(std::basic_string_view<uint8_t>(
                reinterpret_cast<uint8_t *>(&record), sizeof(record))),
            std::make_pair(BtrieveError::Success, 5u));

  std::pair<bool, Record> data(driver.getRecord(5));
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  ASSERT_STREQ(dbRecord->key0, "Paladine");
  ASSERT_EQ(+dbRecord->key1, 31337);
  ASSERT_STREQ(dbRecord->key2, "In orbe terrarum, optimus sum");
  ASSERT_EQ(+dbRecord->key3, 5u);

  ASSERT_EQ(driver.getRecordCount(), 5u);
}

TEST_F(BtrieveDriverTest, InsertionTestManualAutoincrementedValue) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  MBBSEmuRecordStruct record;
  memset(&record, 0, sizeof(record));
  strcpy(record.key0, "Paladine");
  record.key1 = 31337;
  strcpy(record.key2, "In orbe terrarum, optimus sum");
  record.key3 = 4444;  // set a manual value for the autoincrement value

  ASSERT_EQ(driver.insertRecord(std::basic_string_view<uint8_t>(
                reinterpret_cast<uint8_t *>(&record), sizeof(record))),
            std::make_pair(BtrieveError::Success, 5u));

  std::pair<bool, Record> data(driver.getRecord(5));
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  ASSERT_STREQ(dbRecord->key0, "Paladine");
  ASSERT_EQ(+dbRecord->key1, 31337);
  ASSERT_STREQ(dbRecord->key2, "In orbe terrarum, optimus sum");
  ASSERT_EQ(+dbRecord->key3, 4444u);

  ASSERT_EQ(driver.getRecordCount(), 5u);
}

TEST_F(BtrieveDriverTest, InsertionTestSubSize) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  MBBSEmuRecordStruct record;
  memset(&record, 0, sizeof(record));
  strcpy(record.key0, "Paladine");
  record.key1 = 31337;
  strcpy(record.key2, "In orbe terrarum, optimus sum");
  record.key3 = 4444;  // set a manual value for the autoincrement value

  // chop off the last 14 bytes rather than the full 74
  ASSERT_EQ(driver.insertRecord(std::basic_string_view<uint8_t>(
                reinterpret_cast<uint8_t *>(&record), sizeof(record) - 14)),
            std::make_pair(BtrieveError::Success, 5u));
  std::pair<bool, Record> data(driver.getRecord(5));
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  ASSERT_STREQ(dbRecord->key0, "Paladine");
  ASSERT_EQ(+dbRecord->key1, 31337);
  ASSERT_STREQ(dbRecord->key2, "In orbe terrarum, opti");  // cut off
  ASSERT_EQ(+dbRecord->key3, 5u);

  ASSERT_EQ(driver.getRecordCount(), 5u);
}

TEST_F(BtrieveDriverTest, InsertionConstraintFailure) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  MBBSEmuRecordStruct record;
  memset(&record, 0, sizeof(record));
  strcpy(record.key0, "Paladine");
  record.key1 = 3444;  // key constraint right here
  strcpy(record.key2, "In orbe terrarum, optimus sum");
  record.key3 = 4444;  // set a manual value for the autoincrement value

  ASSERT_EQ(driver.insertRecord(std::basic_string_view<uint8_t>(
                reinterpret_cast<uint8_t *>(&record), sizeof(record))),
            std::make_pair(BtrieveError::DuplicateKeyValue, 0u));

  ASSERT_EQ(driver.getRecordCount(), 4u);
}

TEST_F(BtrieveDriverTest, UpdateTest) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  MBBSEmuRecordStruct record;
  memset(&record, 0, sizeof(record));
  strcpy(record.key0, "Sysop");
  record.key1 = 31337;  // key constraint right here
  strcpy(record.key2, "In orbe terrarum, optimus sum");
  record.key3 = 1;

  ASSERT_EQ(driver.updateRecord(
                1, std::basic_string_view<uint8_t>(
                       reinterpret_cast<uint8_t *>(&record), sizeof(record))),
            BtrieveError::Success);

  std::pair<bool, Record> data(driver.getRecord(1));
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  ASSERT_STREQ(dbRecord->key0, "Sysop");
  ASSERT_EQ(+dbRecord->key1, 31337);
  ASSERT_STREQ(dbRecord->key2, "In orbe terrarum, optimus sum");
  ASSERT_EQ(+dbRecord->key3, 1u);

  ASSERT_EQ(driver.getRecordCount(), 4u);
}

TEST_F(BtrieveDriverTest, UpdateTestSubSize) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  MBBSEmuRecordStruct record;
  memset(&record, 0, sizeof(record));
  strcpy(record.key0, "Sysop");
  record.key1 = 31337;
  strcpy(record.key2, "In orbe terrarum, optimus sum");
  record.key3 = 0x02020202;

  // we shorten the data by 3 bytes, meaning Key3 data is still valid, and is a
  // single byte of 2. The code will upsize to the full 74 bytes, filling in 0
  // for the rest of Key3 data, so Key3 starts as 0x02 but grows to 0x02000000
  // (little endian == 2) We have to keep Key3 as 2 since this key is marked
  // non-modifiable
  ASSERT_EQ(driver.updateRecord(2, std::basic_string_view<uint8_t>(
                                       reinterpret_cast<uint8_t *>(&record),
                                       sizeof(record) - 3)),
            BtrieveError::Success);

  std::pair<bool, Record> data(driver.getRecord(2));
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  ASSERT_STREQ(dbRecord->key0, "Sysop");
  ASSERT_EQ(+dbRecord->key1, 31337);
  ASSERT_STREQ(dbRecord->key2, "In orbe terrarum, optimus sum");
  ASSERT_EQ(+dbRecord->key3, 2u);  // truncated down to 2

  ASSERT_EQ(driver.getRecordCount(), 4u);
}

TEST_F(BtrieveDriverTest, UpdateConstraintFailedTest) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  MBBSEmuRecordStruct record;
  memset(&record, 0, sizeof(record));
  // key 0 is not modifiable, so keep it: changing it as well makes Btrieve
  // (and this driver) report NonModifiableKeyValue instead
  strcpy(record.key0, "Sysop");
  record.key1 = 7776;
  strcpy(record.key2, "In orbe terrarum, optimus sum");
  record.key3 = 1;

  ASSERT_EQ(driver.updateRecord(
                1, std::basic_string_view<uint8_t>(
                       reinterpret_cast<uint8_t *>(&record), sizeof(record))),
            BtrieveError::DuplicateKeyValue);

  std::pair<bool, Record> data(driver.getRecord(1));
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  ASSERT_STREQ(dbRecord->key0, "Sysop");
  ASSERT_EQ(+dbRecord->key1, 3444);
  ASSERT_STREQ(dbRecord->key2, "3444");
  ASSERT_EQ(+dbRecord->key3, 1u);

  ASSERT_EQ(driver.getRecordCount(), 4u);
}

TEST_F(BtrieveDriverTest, UpdateTestNonModifiableKeyModifiedFailed) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  MBBSEmuRecordStruct record;
  memset(&record, 0, sizeof(record));
  strcpy(record.key0,
         "Changed");  // this key isn't modifiable, but we try anyways
  record.key1 = 3444;
  strcpy(record.key2, "In orbe terrarum, optimus sum");
  record.key3 = 333333;  // this key isn't modifiable, but we try anyways

  EXPECT_EQ(driver.updateRecord(
                1, std::basic_string_view<uint8_t>(
                       reinterpret_cast<uint8_t *>(&record), sizeof(record))),
            BtrieveError::NonModifiableKeyValue);

  std::pair<bool, Record> data(driver.getRecord(1));
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  EXPECT_STREQ(dbRecord->key0, "Sysop");
  EXPECT_EQ(+dbRecord->key1, 3444);
  EXPECT_STREQ(dbRecord->key2, "3444");
  EXPECT_EQ(+dbRecord->key3, 1u);

  ASSERT_EQ(driver.getRecordCount(), 4u);
}

TEST_F(BtrieveDriverTest, UpdateInvalidKeyNumber) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  MBBSEmuRecordStruct record;
  memset(&record, 0, sizeof(record));
  strcpy(record.key0,
         "Changed");  // this key isn't modifiable, but we try anyways
  record.key1 = 3444;
  strcpy(record.key2, "In orbe terrarum, optimus sum");
  record.key3 = 333333;  // this key isn't modifiable, but we try anyways

  EXPECT_EQ(driver.updateRecord(
                5, std::basic_string_view<uint8_t>(
                       reinterpret_cast<uint8_t *>(&record), sizeof(record))),
            BtrieveError::InvalidPositioning);

  ASSERT_EQ(driver.getRecordCount(), 4u);
}

TEST_F(BtrieveDriverTest, SeekByKeyStringDuplicates) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  // longer than the key, to test truncation; zero padded past "Sysop"
  const uint8_t keyBuffer[255] = {'S', 'y', 's', 'o', 'p'};
  auto key = std::basic_string_view<uint8_t>(keyBuffer, sizeof(keyBuffer));

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 1u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 2u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 3u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 4u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 4u);
}

TEST_F(BtrieveDriverTest, SeekByKeyStringDuplicatesUpAndDown) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>("Sysop"), 5);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 1u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 2u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 3u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 4u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 4u);

  // let's go backwards now
  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 3u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 2u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 1u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 1u);

  // forward for one last test
  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 2u);
  // back one last time to test in-middle previous
  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 1u);
}

TEST_F(BtrieveDriverTest, SeekByKeyString) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>("StringValue"), 11);

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 3u);

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 4u);

  std::pair<bool, Record> data(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "stringValue");

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryNext),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 4u);

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 3u);

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 2u);

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 1u);

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 1u);
}

TEST_F(BtrieveDriverTest, SeekByKeyInteger) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  uint32_t value = 1052234073;

  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&value), sizeof(value));

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 3u);

  std::pair<bool, Record> data(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 1052234073);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryNext),
            BtrieveError::EndOfFile);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 2u);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 1u);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 4u);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getRecord().second.getPosition(), 4u);
}

TEST_F(BtrieveDriverTest, SeekByKeyNotFound) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>("Sysop2"), 6);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryEqual),
            BtrieveError::KeyValueNotFound);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::InvalidPositioning);
  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryPrevious),
            BtrieveError::InvalidPositioning);
}

TEST_F(BtrieveDriverTest, SeekByKeyFirstString) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryFirst),
            BtrieveError::Success);
  std::pair<bool, Record> data(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "3444");

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryNext),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "7776");

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 3u);

  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "StringValue");

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 4u);

  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "stringValue");

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryNext),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 4u);
}

TEST_F(BtrieveDriverTest, SeekByKeyFirstInteger) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  ASSERT_EQ(driver.performOperation(1, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryFirst),
            BtrieveError::Success);
  std::pair<bool, Record> data(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 4u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, -615634567);

  ASSERT_EQ(driver.performOperation(1, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryNext),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 1u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 3444);

  ASSERT_EQ(driver.performOperation(1, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryNext),
            BtrieveError::Success);

  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 7776);

  ASSERT_EQ(driver.performOperation(1, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryNext),
            BtrieveError::Success);

  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 3u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 1052234073);

  ASSERT_EQ(driver.performOperation(1, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryNext),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 3u);
}

TEST_F(BtrieveDriverTest, SeekByKeyFirstNotFound) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  driver.deleteAll();

  ASSERT_EQ(driver.performOperation(0, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryFirst),
            BtrieveError::EndOfFile);

  ASSERT_EQ(driver.performOperation(0, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryNext),
            BtrieveError::InvalidPositioning);

  ASSERT_EQ(driver.performOperation(0, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryPrevious),
            BtrieveError::InvalidPositioning);
}

TEST_F(BtrieveDriverTest, SeekByKeyLastString) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryLast),
            BtrieveError::Success);
  std::pair<bool, Record> data(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 4u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "stringValue");

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryNext),
            BtrieveError::EndOfFile);

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryPrevious),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 3u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "StringValue");

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryPrevious),
            BtrieveError::Success);

  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "7776");

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryPrevious),
            BtrieveError::Success);

  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 1u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "3444");

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 1u);
}

TEST_F(BtrieveDriverTest, SeekByKeyLastInteger) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  ASSERT_EQ(driver.performOperation(1, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryLast),
            BtrieveError::Success);
  std::pair<bool, Record> data(driver.getRecord());
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 3u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const MBBSEmuRecordStruct *dbRecord =
      reinterpret_cast<const MBBSEmuRecordStruct *>(
          data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 1052234073);

  ASSERT_EQ(driver.performOperation(1, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryPrevious),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 7776);

  ASSERT_EQ(driver.performOperation(1, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryPrevious),
            BtrieveError::Success);

  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 1u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 3444);

  ASSERT_EQ(driver.performOperation(1, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryPrevious),
            BtrieveError::Success);

  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 4u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, -615634567);

  ASSERT_EQ(driver.performOperation(1, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 4u);
}

TEST_F(BtrieveDriverTest, SeekByKeyLastNotFound) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  driver.deleteAll();

  ASSERT_EQ(driver.performOperation(0, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryLast),
            BtrieveError::EndOfFile);

  ASSERT_EQ(driver.performOperation(0, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryNext),
            BtrieveError::InvalidPositioning);

  ASSERT_EQ(driver.performOperation(0, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryPrevious),
            BtrieveError::InvalidPositioning);
}

TEST_F(BtrieveDriverTest, SeekByKeyGreaterString) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>("7776"), 4);

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryGreater),
            BtrieveError::Success);

  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 3u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const auto *dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "StringValue");

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryNext),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 4u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "stringValue");

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryNext),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 4u);
}

TEST_F(BtrieveDriverTest, SeekByKeyGreaterInteger) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  uint32_t value = 3444;
  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&value), 4);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryGreater),
            BtrieveError::Success);

  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const auto *dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 7776);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryNext),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 3u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 1052234073);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryNext),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 3u);
}

TEST_F(BtrieveDriverTest, SeekByKeyGreaterNotFound) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  uint32_t value = 2000000000;
  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&value), sizeof(value));

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryGreater),
            BtrieveError::EndOfFile);
}

TEST_F(BtrieveDriverTest, SeekByKeyGreaterOrEqualString) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>("7776"), 4);

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryGreaterOrEqual),
            BtrieveError::Success);

  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const auto *dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "7776");

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryNext),
            BtrieveError::Success);

  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 3u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "StringValue");

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryNext),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 4u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "stringValue");

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryNext),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 4u);
}

TEST_F(BtrieveDriverTest, SeekByKeyGreaterOrEqualInteger) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  uint32_t value = 3444;
  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&value), 4);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryGreaterOrEqual),
            BtrieveError::Success);

  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 1u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const auto *dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 3444);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryNext),
            BtrieveError::Success);

  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 7776);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryNext),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 3u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 1052234073);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryNext),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 3u);
}

TEST_F(BtrieveDriverTest, SeekByKeyGreaterOrEqualNotFound) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  uint32_t value = 2000000000;
  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&value), sizeof(value));

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryGreaterOrEqual),
            BtrieveError::EndOfFile);
}

TEST_F(BtrieveDriverTest, SeekByKeyLessString) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>("7776"), 4);

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryLess),
            BtrieveError::Success);

  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 1u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const auto *dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "3444");

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 1u);
}

TEST_F(BtrieveDriverTest, SeekByKeyLessInteger) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  uint32_t value = 7776;
  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&value), 4);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryLess),
            BtrieveError::Success);

  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 1u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const auto *dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 3444);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 4u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, -615634567);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 4u);
}

TEST_F(BtrieveDriverTest, SeekByKeyLessNotFound) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  uint32_t value = -2000000000;
  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&value), sizeof(value));

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryLess),
            BtrieveError::EndOfFile);
}

TEST_F(BtrieveDriverTest, SeekByKeyLessOrEqualString) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>("7776"), 4);

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryLessOrEqual),
            BtrieveError::Success);

  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const auto *dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "7776");

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryPrevious),
            BtrieveError::Success);

  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 1u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_STREQ(dbRecord->key2, "3444");

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 1u);
}

TEST_F(BtrieveDriverTest, SeekByKeyLessOrEqualInteger) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  uint32_t value = 7776;
  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&value), 4);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryLessOrEqual),
            BtrieveError::Success);

  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const auto *dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 7776);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryPrevious),
            BtrieveError::Success);

  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 1u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 3444);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 4u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, -615634567);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 4u);
}

TEST_F(BtrieveDriverTest, SeekByKeyLessOrEqualNotFound) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  uint32_t value = -2000000000;
  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&value), sizeof(value));

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryLessOrEqual),
            BtrieveError::EndOfFile);
}

TEST_F(BtrieveDriverTest, SeekByKeyEqualWithDuplicates) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  const char *sysopKey = "Sysop";
  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(sysopKey), strlen(sysopKey));

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 1u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 2u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 3u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 4u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 4u);
}

TEST_F(BtrieveDriverTest, SeekByKeyEqualWithDuplicatesUpAndDown) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  const char *sysopKey = "Sysop";
  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(sysopKey), strlen(sysopKey));

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 1u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 2u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 3u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 4u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::EndOfFile);
  ASSERT_EQ(driver.getPosition(), 4u);

  // now go backwards
  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 3u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 2u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 1u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);

  // and up one and back down again for good measure
  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 2u);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 1u);
}

// MBMGEPLT.DAT has 22 records whose key 2 (2-byte unsigned binary, duplicates
// allowed) is 1, 2 or 3. Btrieve returns duplicates in insertion (position)
// order when moving forward and the reverse when moving backward.
static const std::vector<unsigned int> MBMGEPLT_KEY2_ORDER = {
    7, 8, 10, 16, 18, 19, 20, 21,  // key 2 == 1
    1, 2, 3,  11, 12, 13, 14, 22,  // key 2 == 2
    4, 5, 6,  9,  15, 17,          // key 2 == 3
};

static std::vector<unsigned int> collectPositions(BtrieveDriver &driver,
                                                  OperationCode continuation) {
  std::vector<unsigned int> positions;
  do {
    positions.push_back(driver.getPosition());
  } while (driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                   continuation) == BtrieveError::Success);
  return positions;
}

static void verifyMbmgepltKey2Ordering(BtrieveDriver &driver) {
  const uint16_t two = 2;
  const auto keyTwo = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&two), sizeof(two));
  const std::vector<unsigned int> &forward = MBMGEPLT_KEY2_ORDER;
  const std::vector<unsigned int> reverse(forward.rbegin(), forward.rend());

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryFirst),
            BtrieveError::Success);
  EXPECT_EQ(collectPositions(driver, OperationCode::QueryNext), forward);

  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryLast),
            BtrieveError::Success);
  EXPECT_EQ(collectPositions(driver, OperationCode::QueryPrevious), reverse);

  // MBBSEmu issue #641: agebtv(key 2 == 2) followed by qnxbtv
  ASSERT_EQ(driver.performOperation(2, keyTwo, OperationCode::QueryEqual),
            BtrieveError::Success);
  EXPECT_EQ(collectPositions(driver, OperationCode::QueryNext),
            std::vector<unsigned int>(forward.begin() + 8, forward.end()));

  ASSERT_EQ(
      driver.performOperation(2, keyTwo, OperationCode::QueryGreaterOrEqual),
      BtrieveError::Success);
  EXPECT_EQ(collectPositions(driver, OperationCode::QueryNext),
            std::vector<unsigned int>(forward.begin() + 8, forward.end()));

  ASSERT_EQ(driver.performOperation(2, keyTwo, OperationCode::QueryGreater),
            BtrieveError::Success);
  EXPECT_EQ(collectPositions(driver, OperationCode::QueryNext),
            std::vector<unsigned int>(forward.begin() + 16, forward.end()));

  ASSERT_EQ(driver.performOperation(2, keyTwo, OperationCode::QueryLessOrEqual),
            BtrieveError::Success);
  EXPECT_EQ(collectPositions(driver, OperationCode::QueryPrevious),
            std::vector<unsigned int>(reverse.begin() + 6, reverse.end()));

  ASSERT_EQ(driver.performOperation(2, keyTwo, OperationCode::QueryLess),
            BtrieveError::Success);
  EXPECT_EQ(collectPositions(driver, OperationCode::QueryPrevious),
            std::vector<unsigned int>(reverse.begin() + 14, reverse.end()));

  // changing direction in the middle of a run of duplicates
  ASSERT_EQ(driver.performOperation(2, keyTwo, OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 1u);
  for (auto [operation, expectedPosition] :
       std::vector<std::pair<OperationCode, unsigned int>>{
           {OperationCode::QueryNext, 2},
           {OperationCode::QueryNext, 3},
           {OperationCode::QueryPrevious, 2},
           {OperationCode::QueryPrevious, 1},
           {OperationCode::QueryPrevious, 21},
           {OperationCode::QueryNext, 1},
       }) {
    ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                      operation),
              BtrieveError::Success);
    EXPECT_EQ(driver.getPosition(), expectedPosition);
  }

  // gabbtv(position 12, key 2) followed by qnxbtv / qprbtv
  ASSERT_EQ(driver.logicalCurrencySeek(2, 12), BtrieveError::Success);
  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryNext),
            BtrieveError::Success);
  EXPECT_EQ(driver.getPosition(), 13u);

  ASSERT_EQ(driver.logicalCurrencySeek(2, 12), BtrieveError::Success);
  ASSERT_EQ(driver.performOperation(2, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryPrevious),
            BtrieveError::Success);
  EXPECT_EQ(driver.getPosition(), 11u);
}

TEST_F(BtrieveDriverTest, SeekByKeyDuplicatesOrderedByPosition) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto dat = tempPath->copyToTempPath("assets/MBMGEPLT.DAT");
  ASSERT_EQ(driver.open(dat.c_str()), BtrieveError::Success);

  verifyMbmgepltKey2Ordering(driver);
}

// Duplicate ordering must not depend on SQLite happening to walk the key's
// index. Without the index, SQLite sorts and keeps duplicates in table (id)
// order even for DESC, so backwards traversal breaks unless id is an explicit
// tiebreaker.
TEST_F(BtrieveDriverTest, SeekByKeyDuplicatesOrderedByPositionWithoutIndex) {
  auto dat = tempPath->copyToTempPath("assets/MBMGEPLT.DAT");

  {
    BtrieveDriver driver(std::make_unique<SqliteDatabase>());
    ASSERT_EQ(driver.open(dat.c_str()), BtrieveError::Success);
  }

  sqlite3 *db;
  ASSERT_EQ(sqlite3_open_v2(fromPath(std::filesystem::path(dat)).c_str(), &db,
                            SQLITE_OPEN_READWRITE, nullptr),
            SQLITE_OK);
  ASSERT_EQ(sqlite3_exec(db, "DROP INDEX key_2_index", nullptr, nullptr,
                         nullptr),
            SQLITE_OK);
  sqlite3_close(db);

  BtrieveDriver driver(std::make_unique<SqliteDatabase>());
  ASSERT_EQ(driver.open(dat.c_str()), BtrieveError::Success);

  verifyMbmgepltKey2Ordering(driver);
}

const unsigned int ACS_RECORD_LENGTH = 128;

static std::vector<char> upperACS() {
  std::vector<char> ret(ACS_LENGTH);
  char *acs = ret.data();

  for (int i = 0; i < ACS_LENGTH; ++i) {
    acs[i] = (char)i;
  }
  // make uppercase
  for (int i = 'a'; i <= 'z'; ++i) {
    acs[i] = toupper(acs[i]);
  }

  return ret;
}

// Reads a T at data, which needn't be aligned for it.
template <typename T>
static T readAt(const uint8_t *data) {
  T value;
  memcpy(&value, data, sizeof(value));
  return value;
}

static std::vector<uint8_t> createRecord(const char *username, float value1 = 0,
                                         double value2 = 0) {
  std::vector<uint8_t> record(ACS_RECORD_LENGTH);

  memset(record.data(), 0xFF, record.size());
  strcpy(reinterpret_cast<char *>(record.data() + 2), username);

  // memcpy, as offset 68 isn't aligned for a double
  memcpy(record.data() + 64, &value1, sizeof(value1));
  memcpy(record.data() + 68, &value2, sizeof(value2));

  return record;
}

static BtrieveDatabase createACSBtrieveDatabase(KeyDataType stringKeyDataType) {
  std::vector<Key> keys;
  uint16_t pageLength = 512;
  unsigned int pageCount = 1;
  unsigned int recordLength = ACS_RECORD_LENGTH;
  unsigned int physicalRecordLength = ACS_RECORD_LENGTH;
  unsigned int recordCount = 0;
  unsigned int fileLength = pageCount * pageLength;

  std::vector<char> acs = upperACS();

  KeyDefinition keyDefinition(0, 30, 2, stringKeyDataType,
                              UseExtendedDataType | NumberedACS, false, 0, 0, 0,
                              "acsName", acs);

  keys.push_back(Key(&keyDefinition, 1));

  keyDefinition = KeyDefinition(1, 4, 64, KeyDataType::Float,
                                UseExtendedDataType | Duplicates, false, 0, 0,
                                0, "", std::vector<char>());

  keys.push_back(Key(&keyDefinition, 1));

  keyDefinition = KeyDefinition(2, 8, 68, KeyDataType::Float,
                                UseExtendedDataType | Duplicates, false, 0, 0,
                                0, "", std::vector<char>());

  keys.push_back(Key(&keyDefinition, 1));

  return BtrieveDatabase(keys, pageLength, pageCount, recordLength,
                         physicalRecordLength, recordCount, fileLength,
                         RecordType::Fixed, false, 0);
}

TEST_F(BtrieveDriverTest, ACSSeekByKey_Zstring) {
  auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
  SqliteDatabase *database = ownedDatabase.get();
  BtrieveDriver driver(std::move(ownedDatabase));

  auto recordLoader = database->create(
      _TEXT("unused.db"), createACSBtrieveDatabase(KeyDataType::Zstring));
  recordLoader->onRecordsComplete();

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("Sysop").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::Success, 1u));

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("Paladine").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::Success, 2u));

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("Testing").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::Success, 3u));

  std::basic_string_view<uint8_t> key(
      reinterpret_cast<const uint8_t *>("paladine"), 8);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryEqual),
            BtrieveError::Success);
  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), ACS_RECORD_LENGTH);
  ASSERT_EQ(memcmp(data.second.getData().data() + 2, "Paladine", 8), 0);
}

TEST_F(BtrieveDriverTest, ACSSeekByKey_String) {
  auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
  SqliteDatabase *database = ownedDatabase.get();
  BtrieveDriver driver(std::move(ownedDatabase));

  auto recordLoader = database->create(
      _TEXT("unused.db"), createACSBtrieveDatabase(KeyDataType::String));
  recordLoader->onRecordsComplete();

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("Sysop").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::Success, 1u));

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("Paladine").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::Success, 2u));

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("Testing").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::Success, 3u));

  char searchKey[30];
  memset(searchKey, 0xFF, sizeof(searchKey));
  strcpy(searchKey, "paladine");

  std::basic_string_view<uint8_t> key(
      reinterpret_cast<const uint8_t *>(searchKey), 30);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryEqual),
            BtrieveError::Success);
  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), ACS_RECORD_LENGTH);
  ASSERT_EQ(memcmp(data.second.getData().data() + 2, "Paladine", 8), 0);
  ASSERT_EQ(data.second.getData().data()[10], 0);
  ASSERT_EQ(memcmp(data.second.getData().data() + 11, searchKey + 9, 21), 0);
}

TEST_F(BtrieveDriverTest, ACSSeekByKey_Lstring) {
  auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
  SqliteDatabase *database = ownedDatabase.get();
  BtrieveDriver driver(std::move(ownedDatabase));

  auto recordLoader = database->create(
      _TEXT("unused.db"), createACSBtrieveDatabase(KeyDataType::Lstring));
  recordLoader->onRecordsComplete();

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("Sysop").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::Success, 1u));

  auto record = createRecord("Paladine");
  // make this an Lstring
  record.data()[2] = 8;
  memcpy(record.data() + 3, "Paladine", 8);

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                record.data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::Success, 2u));

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("Testing").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::Success, 3u));

  char searchKey[30];
  memset(searchKey, 0xFF, sizeof(searchKey));
  searchKey[0] = 8;
  memcpy(searchKey + 1, "paladine", 8);

  std::basic_string_view<uint8_t> key(
      reinterpret_cast<const uint8_t *>(searchKey), 30);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryEqual),
            BtrieveError::Success);
  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), ACS_RECORD_LENGTH);
  ASSERT_EQ(data.second.getData()[2], 8);  // Lstring length
  ASSERT_EQ(memcmp(data.second.getData().data() + 3, "Paladine", 8), 0);
  ASSERT_EQ(data.second.getData().data()[11], 0xFF);  // no null terminator
}

TEST_F(BtrieveDriverTest, ACSInsertDuplicateFails) {
  auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
  SqliteDatabase *database = ownedDatabase.get();
  BtrieveDriver driver(std::move(ownedDatabase));

  auto recordLoader = database->create(
      _TEXT("unused.db"), createACSBtrieveDatabase(KeyDataType::Zstring));
  recordLoader->onRecordsComplete();

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("Sysop").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::Success, 1u));

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("sysop").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::DuplicateKeyValue, 0u));

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("SysOp").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::DuplicateKeyValue, 0u));

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("SysoP").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::DuplicateKeyValue, 0u));
}

TEST_F(BtrieveDriverTest, FloatSeekByKey) {
  auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
  SqliteDatabase *database = ownedDatabase.get();
  BtrieveDriver driver(std::move(ownedDatabase));

  auto recordLoader = database->create(
      _TEXT("unused.db"), createACSBtrieveDatabase(KeyDataType::Zstring));
  recordLoader->onRecordsComplete();

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("Sysop", 1.0f, 2.0).data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::Success, 1u));

  ASSERT_EQ(
      database->insertRecord(std::basic_string_view<uint8_t>(
          createRecord("Paladine", -1.0f, -2.0).data(), ACS_RECORD_LENGTH)),
      std::make_pair(BtrieveError::Success, 2u));

  float fkey = -1.0f;
  std::basic_string_view<uint8_t> key(reinterpret_cast<const uint8_t *>(&fkey),
                                      sizeof(fkey));

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryEqual),
            BtrieveError::Success);
  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), ACS_RECORD_LENGTH);
  ASSERT_EQ(memcmp(data.second.getData().data() + 2, "Paladine", 8), 0);
  ASSERT_EQ(readAt<float>(data.second.getData().data() + 64), -1.0f);
  ASSERT_EQ(readAt<double>(data.second.getData().data() + 68), -2.0);

  double dkey = 2.0f;
  key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&dkey), sizeof(dkey));

  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryEqual),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 1u);
  ASSERT_EQ(data.second.getData().size(), ACS_RECORD_LENGTH);
  ASSERT_EQ(memcmp(data.second.getData().data() + 2, "Sysop", 6), 0);
  ASSERT_EQ(readAt<float>(data.second.getData().data() + 64), 1.0f);
  ASSERT_EQ(readAt<double>(data.second.getData().data() + 68), 2.0);
}

static BtrieveDatabase createKeylessBtrieveDatabase() {
  std::vector<Key> keys;
  uint16_t pageLength = 512;
  unsigned int pageCount = 1;
  unsigned int recordLength = ACS_RECORD_LENGTH;
  unsigned int physicalRecordLength = ACS_RECORD_LENGTH;
  unsigned int recordCount = 0;
  unsigned int fileLength = pageCount * pageLength;

  return BtrieveDatabase(keys, pageLength, pageCount, recordLength,
                         physicalRecordLength, recordCount, fileLength,
                         RecordType::Fixed, false, 0);
}

TEST_F(BtrieveDriverTest, KeylessDatabaseEnumeration) {
  auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
  SqliteDatabase *database = ownedDatabase.get();
  BtrieveDriver driver(std::move(ownedDatabase));

  auto recordLoader =
      database->create(_TEXT("unused.db"), createKeylessBtrieveDatabase());
  recordLoader->onRecordLoaded(std::basic_string_view<uint8_t>(
      createRecord("Sysop").data(), ACS_RECORD_LENGTH));
  recordLoader->onRecordLoaded(std::basic_string_view<uint8_t>(
      createRecord("Paladine").data(), ACS_RECORD_LENGTH));
  recordLoader->onRecordLoaded(std::basic_string_view<uint8_t>(
      createRecord("Testing").data(), ACS_RECORD_LENGTH));
  recordLoader->onRecordsComplete();

  ASSERT_EQ(database->insertRecord(std::basic_string_view<uint8_t>(
                createRecord("paladine").data(), ACS_RECORD_LENGTH)),
            std::make_pair(BtrieveError::Success, 4u));

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepFirst),
            BtrieveError::Success);
  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 1u);
  ASSERT_EQ(data.second.getData().size(), ACS_RECORD_LENGTH);
  ASSERT_EQ(memcmp(data.second.getData().data() + 2, "Sysop", 5), 0);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepPrevious),
            BtrieveError::EndOfFile);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepNext),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), ACS_RECORD_LENGTH);
  ASSERT_EQ(memcmp(data.second.getData().data() + 2, "Paladine", 8), 0);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepNext),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 3u);
  ASSERT_EQ(data.second.getData().size(), ACS_RECORD_LENGTH);
  ASSERT_EQ(memcmp(data.second.getData().data() + 2, "Testing", 7), 0);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepNext),
            BtrieveError::Success);
  data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 4u);
  ASSERT_EQ(data.second.getData().size(), ACS_RECORD_LENGTH);
  ASSERT_EQ(memcmp(data.second.getData().data() + 2, "paladine", 5), 0);

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::StepNext),
            BtrieveError::EndOfFile);
}

TEST_F(BtrieveDriverTest, KeylessDataQueryFails) {
  auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
  SqliteDatabase *database = ownedDatabase.get();
  BtrieveDriver driver(std::move(ownedDatabase));

  auto recordLoader =
      database->create(_TEXT("unused.db"), createKeylessBtrieveDatabase());
  recordLoader->onRecordLoaded(std::basic_string_view<uint8_t>(
      createRecord("Sysop").data(), ACS_RECORD_LENGTH));
  recordLoader->onRecordLoaded(std::basic_string_view<uint8_t>(
      createRecord("Paladine").data(), ACS_RECORD_LENGTH));
  recordLoader->onRecordLoaded(std::basic_string_view<uint8_t>(
      createRecord("Testing").data(), ACS_RECORD_LENGTH));
  recordLoader->onRecordsComplete();

  ASSERT_EQ(driver.performOperation(-1, std::basic_string_view<uint8_t>(),
                                    OperationCode::QueryEqual),
            BtrieveError::InvalidKeyNumber);
}

TEST_F(BtrieveDriverTest, SeekByKeyChangeKeyNumbers) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  uint32_t value = 7776;
  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&value), 4);

  ASSERT_EQ(driver.performOperation(1, key, OperationCode::QueryLessOrEqual),
            BtrieveError::Success);

  auto data = driver.getRecord();
  ASSERT_TRUE(data.first);
  ASSERT_EQ(driver.getPosition(), 2u);
  ASSERT_EQ(data.second.getData().size(), 74u);
  const auto *dbRecord = reinterpret_cast<const MBBSEmuRecordStruct *>(
      data.second.getData().data());

  ASSERT_EQ(+dbRecord->key1, 7776);

  ASSERT_EQ(driver.performOperation(0, key, OperationCode::QueryNext),
            BtrieveError::DifferentKeyNumber);
  ASSERT_EQ(driver.performOperation(2, key, OperationCode::QueryNext),
            BtrieveError::DifferentKeyNumber);
  ASSERT_EQ(driver.performOperation(3, key, OperationCode::QueryNext),
            BtrieveError::DifferentKeyNumber);
  ASSERT_EQ(driver.performOperation(4, key, OperationCode::QueryNext),
            BtrieveError::DifferentKeyNumber);
}

TEST_F(BtrieveDriverTest, SeekByKeyInvalidKey) {
  BtrieveDriver driver(std::make_unique<SqliteDatabase>());

  auto mbbsEmuDb = tempPath->copyToTempPath("assets/MBBSEMU.DB");
  driver.open(mbbsEmuDb.c_str());

  uint32_t value = 7776;
  auto key = std::basic_string_view<uint8_t>(
      reinterpret_cast<const uint8_t *>(&value), 4);

  ASSERT_EQ(driver.performOperation(-1, key, OperationCode::QueryLessOrEqual),
            BtrieveError::InvalidKeyNumber);

  ASSERT_EQ(driver.performOperation(4, key, OperationCode::QueryLessOrEqual),
            BtrieveError::InvalidKeyNumber);
}

#pragma pack(push, 1)
typedef struct _tagCompositeRecordStruct {
  int16_t a;
  char name[8];
  uint32_t b;
  uint16_t padding;
} CompositeRecordStruct;
#pragma pack(pop)

static_assert(sizeof(CompositeRecordStruct) == 16);

static std::vector<uint8_t> createCompositeRecord(int16_t a, const char *name,
                                                  uint32_t b) {
  CompositeRecordStruct record;
  memset(&record, 0, sizeof(record));
  record.a = a;
  strncpy(record.name, name, sizeof(record.name));
  record.b = b;

  auto data = reinterpret_cast<const uint8_t *>(&record);
  return std::vector<uint8_t>(data, data + sizeof(record));
}

// key 0 is (a, name), key 1 is (b, a)
static std::vector<uint8_t> createCompositeKey0(int16_t a, const char *name) {
  auto record = createCompositeRecord(a, name, 0);
  record.resize(offsetof(CompositeRecordStruct, b));
  return record;
}

static std::vector<uint8_t> createCompositeKey1(uint32_t b, int16_t a) {
  std::vector<uint8_t> key(sizeof(b) + sizeof(a));
  memcpy(key.data(), &b, sizeof(b));
  memcpy(key.data() + sizeof(b), &a, sizeof(a));
  return key;
}

static std::vector<Key> createCompositeKeys() {
  std::vector<Key> keys;

  KeyDefinition key0[2] = {
      KeyDefinition(0, 2, 0, KeyDataType::Integer,
                    UseExtendedDataType | SegmentedKey, true, 0, 0, 0, "",
                    std::vector<char>()),
      KeyDefinition(0, 8, 2, KeyDataType::Zstring, UseExtendedDataType, false,
                    0, 1, 0, "", std::vector<char>())};
  keys.push_back(Key(key0, 2));

  KeyDefinition key1[2] = {
      KeyDefinition(
          1, 4, 10, KeyDataType::Unsigned,
          UseExtendedDataType | Duplicates | Modifiable | SegmentedKey, true, 1,
          0, 0, "", std::vector<char>()),
      KeyDefinition(1, 2, 0, KeyDataType::Integer,
                    UseExtendedDataType | Duplicates | Modifiable, false, 1, 1,
                    0, "", std::vector<char>())};
  keys.push_back(Key(key1, 2));

  return keys;
}

static BtrieveDatabase createCompositeBtrieveDatabase() {
  return BtrieveDatabase(
      createCompositeKeys(), 512, 1, sizeof(CompositeRecordStruct),
      sizeof(CompositeRecordStruct), 0, 512, RecordType::Fixed, false, 0);
}

// Values chosen so that comparing the segments' raw little endian bytes, as a
// single blob would, orders them incorrectly.
static const struct {
  int16_t a;
  const char *name;
  uint32_t b;
} COMPOSITE_RECORDS[] = {
    {256, "x", 0x100},     // position 1
    {1, "x", 1},           // position 2
    {-1, "x", 1},          // position 3
    {2, "x", 0x10000},     // position 4
    {1, "b", 0xFFFFFFFF},  // position 5
    {1, "a", 1},           // position 6
};

// positions sorted by (a, name)
static const unsigned int COMPOSITE_KEY0_ORDER[] = {3, 6, 5, 2, 4, 1};
// positions sorted by (b, a), duplicates by position
static const unsigned int COMPOSITE_KEY1_ORDER[] = {3, 2, 6, 1, 4, 5};

static void insertCompositeRecords(BtrieveDriver &driver) {
  unsigned int position = 1;
  for (auto &record : COMPOSITE_RECORDS) {
    auto data = createCompositeRecord(record.a, record.name, record.b);
    ASSERT_EQ(driver.insertRecord(
                  std::basic_string_view<uint8_t>(data.data(), data.size())),
              std::make_pair(BtrieveError::Success, position++));
  }
}

static void verifyCompositeOrdering(BtrieveDriver &driver, int keyNumber,
                                    const unsigned int *expected,
                                    size_t numExpected) {
  std::basic_string_view<uint8_t> unused;

  ASSERT_EQ(
      driver.performOperation(keyNumber, unused, OperationCode::QueryFirst),
      BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), expected[0]);
  for (size_t i = 1; i < numExpected; ++i) {
    ASSERT_EQ(
        driver.performOperation(keyNumber, unused, OperationCode::QueryNext),
        BtrieveError::Success);
    ASSERT_EQ(driver.getPosition(), expected[i]);
  }
  ASSERT_EQ(
      driver.performOperation(keyNumber, unused, OperationCode::QueryNext),
      BtrieveError::EndOfFile);

  ASSERT_EQ(
      driver.performOperation(keyNumber, unused, OperationCode::QueryLast),
      BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), expected[numExpected - 1]);
  for (size_t i = numExpected - 1; i > 0; --i) {
    ASSERT_EQ(driver.performOperation(keyNumber, unused,
                                      OperationCode::QueryPrevious),
              BtrieveError::Success);
    ASSERT_EQ(driver.getPosition(), expected[i - 1]);
  }
  ASSERT_EQ(
      driver.performOperation(keyNumber, unused, OperationCode::QueryPrevious),
      BtrieveError::EndOfFile);
}

static std::basic_string_view<uint8_t> view(const std::vector<uint8_t> &data) {
  return std::basic_string_view<uint8_t>(data.data(), data.size());
}

class CompositeKeyTest : public BtrieveDriverTest {
 protected:
  virtual void SetUp() override {
    BtrieveDriverTest::SetUp();

    auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
    database = ownedDatabase.get();
    driver = std::make_unique<BtrieveDriver>(std::move(ownedDatabase));

    auto recordLoader =
        database->create(_TEXT("unused.db"), createCompositeBtrieveDatabase());
    recordLoader->onRecordsComplete();

    insertCompositeRecords(*driver);
  }

  SqliteDatabase *database;  // owned by driver
  std::unique_ptr<BtrieveDriver> driver;
};

TEST_F(CompositeKeyTest, OrdersSegmentsByValue) {
  verifyCompositeOrdering(*driver, 0, COMPOSITE_KEY0_ORDER,
                          std::size(COMPOSITE_KEY0_ORDER));
  verifyCompositeOrdering(*driver, 1, COMPOSITE_KEY1_ORDER,
                          std::size(COMPOSITE_KEY1_ORDER));
}

TEST_F(CompositeKeyTest, QueryEqual) {
  ASSERT_EQ(driver->performOperation(0, view(createCompositeKey0(1, "b")),
                                     OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 5u);

  ASSERT_EQ(driver->performOperation(0, view(createCompositeKey0(256, "x")),
                                     OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 1u);

  ASSERT_EQ(driver->performOperation(0, view(createCompositeKey0(1, "c")),
                                     OperationCode::QueryEqual),
            BtrieveError::KeyValueNotFound);

  ASSERT_EQ(driver->performOperation(1, view(createCompositeKey1(1, 1)),
                                     OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);
}

TEST_F(CompositeKeyTest, QueryRanges) {
  auto key = createCompositeKey0(1, "a");
  ASSERT_EQ(driver->performOperation(0, view(key), OperationCode::QueryGreater),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 5u);

  ASSERT_EQ(driver->performOperation(0, view(key),
                                     OperationCode::QueryGreaterOrEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 6u);

  key = createCompositeKey0(2, "x");
  ASSERT_EQ(driver->performOperation(0, view(key), OperationCode::QueryLess),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);

  ASSERT_EQ(
      driver->performOperation(0, view(key), OperationCode::QueryLessOrEqual),
      BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 4u);

  key = createCompositeKey0(256, "x");
  ASSERT_EQ(driver->performOperation(0, view(key), OperationCode::QueryGreater),
            BtrieveError::EndOfFile);

  key = createCompositeKey0(-1, "x");
  ASSERT_EQ(driver->performOperation(0, view(key), OperationCode::QueryLess),
            BtrieveError::EndOfFile);
}

TEST_F(CompositeKeyTest, ChangeDirectionThroughDuplicates) {
  std::basic_string_view<uint8_t> unused;

  ASSERT_EQ(driver->performOperation(1, view(createCompositeKey1(1, 1)),
                                     OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);

  ASSERT_EQ(driver->performOperation(1, unused, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 6u);

  ASSERT_EQ(driver->performOperation(1, unused, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 1u);

  ASSERT_EQ(driver->performOperation(1, unused, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 6u);

  ASSERT_EQ(driver->performOperation(1, unused, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);

  ASSERT_EQ(driver->performOperation(1, unused, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 3u);

  ASSERT_EQ(driver->performOperation(1, unused, OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);
}

TEST_F(CompositeKeyTest, UniqueAcrossAllSegments) {
  auto record = createCompositeRecord(1, "a", 1234);
  ASSERT_EQ(driver->insertRecord(view(record)),
            std::make_pair(BtrieveError::DuplicateKeyValue, 0u));

  // same first segment, different second segment is fine
  record = createCompositeRecord(1, "c", 1234);
  ASSERT_EQ(driver->insertRecord(view(record)),
            std::make_pair(BtrieveError::Success, 7u));
}

TEST_F(CompositeKeyTest, UpdateNonModifiableSegmentFails) {
  ASSERT_EQ(driver->performOperation(0, view(createCompositeKey0(1, "a")),
                                     OperationCode::QueryEqual),
            BtrieveError::Success);

  // key 1 is modifiable
  auto record = createCompositeRecord(1, "a", 1234);
  ASSERT_EQ(database->updateRecord(6, view(record)), BtrieveError::Success);

  // key 0's second segment isn't
  record = createCompositeRecord(1, "z", 1234);
  ASSERT_EQ(database->updateRecord(6, view(record)),
            BtrieveError::NonModifiableKeyValue);
}

// Version 3 stored composite keys as a blob of the concatenated segment
// bytes, opening one should rebuild the per-segment key columns.
TEST_F(BtrieveDriverTest, UpgradesCompositeKeysFromVersion3) {
  std::string dbPath = tempPath->getTempPath() + "/COMPOSITE.DB";

  sqlite3 *db;
  ASSERT_EQ(
      sqlite3_open_v2(dbPath.c_str(), &db,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr),
      SQLITE_OK);

  std::stringstream sql;
  sql << "CREATE TABLE metadata_t(record_length INTEGER NOT NULL, "
         "physical_record_length INTEGER NOT NULL, page_length INTEGER NOT "
         "NULL, variable_length_records INTEGER NOT NULL, version INTEGER NOT "
         "NULL);"
      << "INSERT INTO metadata_t VALUES(16, 16, 512, 0, 3);"
      << "CREATE TABLE keys_t(id INTEGER PRIMARY KEY, number INTEGER NOT "
         "NULL, segment INTEGER NOT NULL, attributes INTEGER NOT NULL, "
         "data_type INTEGER NOT NULL, offset INTEGER NOT NULL, length INTEGER "
         "NOT NULL, null_value INTEGER NOT NULL, acs_name STRING, acs BLOB, "
         "UNIQUE(number, segment));";
  for (auto &key : createCompositeKeys()) {
    for (auto &segment : key.getSegments()) {
      sql << "INSERT INTO keys_t(number, segment, attributes, data_type, "
             "offset, length, null_value) VALUES("
          << segment.getNumber() << ", " << segment.getSegmentIndex() << ", "
          << segment.getAttributes() << ", "
          << static_cast<int>(segment.getDataType()) << ", "
          << segment.getOffset() << ", " << segment.getLength() << ", 0);";
    }
  }
  sql << "CREATE TABLE data_t(id INTEGER PRIMARY KEY, data BLOB NOT NULL, "
         "key_0 BLOB NOT NULL UNIQUE, key_1 BLOB NOT NULL);"
      << "CREATE UNIQUE INDEX key_0_index on data_t(key_0);"
      << "CREATE INDEX key_1_index on data_t(key_1);"
      << "CREATE TRIGGER non_modifiable BEFORE UPDATE ON data_t BEGIN SELECT "
         "CASE WHEN NEW.key_0 != OLD.key_0 THEN RAISE (ABORT,'You modified a "
         "non-modifiable key_0!') END; END;";
  ASSERT_EQ(sqlite3_exec(db, sql.str().c_str(), nullptr, nullptr, nullptr),
            SQLITE_OK);

  // insert with the concatenated segment bytes version 3 used as keys
  sqlite3_stmt *insert;
  ASSERT_EQ(sqlite3_prepare_v2(db,
                               "INSERT INTO data_t(id, data, key_0, key_1) "
                               "VALUES(?, ?, ?, ?)",
                               -1, &insert, nullptr),
            SQLITE_OK);
  sqlite3_int64 id = 1;
  for (auto &record : COMPOSITE_RECORDS) {
    auto data = createCompositeRecord(record.a, record.name, record.b);
    auto key0 = createCompositeKey0(record.a, record.name);
    auto key1 = createCompositeKey1(record.b, record.a);

    sqlite3_reset(insert);
    sqlite3_bind_int64(insert, 1, id++);
    sqlite3_bind_blob(insert, 2, data.data(), data.size(), SQLITE_TRANSIENT);
    sqlite3_bind_blob(insert, 3, key0.data(), key0.size(), SQLITE_TRANSIENT);
    sqlite3_bind_blob(insert, 4, key1.data(), key1.size(), SQLITE_TRANSIENT);
    ASSERT_EQ(sqlite3_step(insert), SQLITE_DONE);
  }
  sqlite3_finalize(insert);
  sqlite3_close(db);

  {
    BtrieveDriver driver(std::make_unique<SqliteDatabase>());
    ASSERT_EQ(driver.open(toWideString(dbPath.c_str()).c_str()),
              BtrieveError::Success);

    verifyCompositeOrdering(driver, 0, COMPOSITE_KEY0_ORDER,
                            std::size(COMPOSITE_KEY0_ORDER));
    verifyCompositeOrdering(driver, 1, COMPOSITE_KEY1_ORDER,
                            std::size(COMPOSITE_KEY1_ORDER));

    // uniqueness and the non-modifiable trigger survive the rebuild
    auto record = createCompositeRecord(1, "a", 1234);
    ASSERT_EQ(driver.insertRecord(view(record)),
              std::make_pair(BtrieveError::DuplicateKeyValue, 0u));
  }

  ASSERT_EQ(sqlite3_open_v2(dbPath.c_str(), &db, SQLITE_OPEN_READONLY, nullptr),
            SQLITE_OK);
  std::vector<std::string> schema;
  ASSERT_EQ(sqlite_exec(db,
                        "SELECT sql FROM sqlite_master WHERE tbl_name = "
                        "'data_t' AND sql IS NOT NULL ORDER BY name",
                        [&](int numResults, char **data, char **columns) {
                          schema.push_back(data[0]);
                        }),
            SQLITE_OK);
  ASSERT_EQ(sqlite_exec(db, "SELECT version FROM metadata_t",
                        [](int numResults, char **data, char **columns) {
                          ASSERT_STREQ(data[0], "4");
                        }),
            SQLITE_OK);
  sqlite3_close(db);

  EXPECT_EQ(schema,
            std::vector<std::string>(
                {"CREATE TABLE \"data_t\"(id INTEGER PRIMARY KEY, data BLOB "
                 "NOT NULL, key_0_0 INTEGER NOT NULL, key_0_1 TEXT NOT NULL, "
                 "key_1_0 INTEGER NOT NULL, key_1_1 INTEGER NOT NULL)",
                 "CREATE UNIQUE INDEX key_0_index on data_t(key_0_0, key_0_1)",
                 "CREATE INDEX key_1_index on data_t(key_1_0, key_1_1)",
                 "CREATE TRIGGER non_modifiable BEFORE UPDATE ON data_t BEGIN "
                 "SELECT CASE WHEN NEW.key_0_0 IS NOT OLD.key_0_0 THEN RAISE "
                 "(ABORT,'You modified a non-modifiable key_0!') WHEN "
                 "NEW.key_0_1 IS NOT OLD.key_0_1 THEN RAISE (ABORT,'You "
                 "modified a non-modifiable key_0!') END; END"}));
}

#pragma pack(push, 1)
typedef struct _tagIntStringRecordStruct {
  int16_t a;
  char name[8];
} IntStringRecordStruct;
#pragma pack(pop)

static_assert(sizeof(IntStringRecordStruct) == 10);

// name is copied with nameLength bytes, or up to its terminator when 0, so
// callers can put bytes after the terminator
static std::vector<uint8_t> createIntStringRecord(int16_t a, const char *name,
                                                  size_t nameLength = 0) {
  IntStringRecordStruct record;
  memset(&record, 0, sizeof(record));
  record.a = a;
  memcpy(record.name, name, nameLength ? nameLength : strlen(name));

  auto data = reinterpret_cast<const uint8_t *>(&record);
  return std::vector<uint8_t>(data, data + sizeof(record));
}

// Creates an in memory database with one composite key over the record's
// (a INTEGER, name stringType), or (name, a) when stringFirst. The null value
// is 0, so a segment is null when all zero: a == 0, or name is empty. A
// non-empty acs applies to the name segment only.
static std::unique_ptr<BtrieveDriver> createIntStringDriver(
    uint16_t attributes, bool stringFirst = false,
    KeyDataType stringType = KeyDataType::Zstring,
    const std::vector<char> &acs = std::vector<char>()) {
  KeyDefinition intSegment(0, 2, 0, KeyDataType::Integer,
                           UseExtendedDataType | attributes, true, 0, 0, 0, "",
                           std::vector<char>());
  KeyDefinition stringSegment(
      0, 8, 2, stringType,
      UseExtendedDataType | attributes | (acs.empty() ? 0 : NumberedACS), true,
      0, 0, 0, acs.empty() ? "" : "upper", acs);
  KeyDefinition segments[2] = {stringFirst ? stringSegment : intSegment,
                               stringFirst ? intSegment : stringSegment};

  auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
  SqliteDatabase *database = ownedDatabase.get();
  auto driver = std::make_unique<BtrieveDriver>(std::move(ownedDatabase));
  database
      ->create(_TEXT("unused.db"),
               BtrieveDatabase({Key(segments, 2)}, 512, 1,
                               sizeof(IntStringRecordStruct),
                               sizeof(IntStringRecordStruct), 0, 512,
                               RecordType::Fixed, false, 0))
      ->onRecordsComplete();
  return driver;
}

static const struct {
  int16_t a;
  const char *name;
} INT_STRING_RECORDS[] = {
    {1, ""},       // position 1
    {-1, "a"},     // position 2
    {0, ""},       // position 3
    {-32768, "z"}, // position 4
    {32767, ""},   // position 5
    {-256, ""},    // position 6
    {-1, ""},      // position 7
    {0, "a"},      // position 8
    {255, "a"},    // position 9
    {-32768, ""},  // position 10
};

static void insertIntStringRecords(BtrieveDriver &driver) {
  unsigned int position = 1;
  for (auto &record : INT_STRING_RECORDS) {
    ASSERT_EQ(driver.insertRecord(
                  view(createIntStringRecord(record.a, record.name))),
              std::make_pair(BtrieveError::Success, position++));
  }
}

// Negative and positive integers sort by value, -256 (raw bytes 00 FF) before
// -1 (FF FF), and an empty string sorts first within the same integer.
TEST_F(BtrieveDriverTest, CompositeIntStringOrdersSignsAndEmptyStrings) {
  auto driver = createIntStringDriver(Duplicates);
  insertIntStringRecords(*driver);

  static const unsigned int EXPECTED[] = {10, 4, 6, 7, 2, 3, 8, 1, 9, 5};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));
}

TEST_F(BtrieveDriverTest, CompositeStringIntOrdersEmptyStringsAndSigns) {
  auto driver = createIntStringDriver(Duplicates, /* stringFirst= */ true);
  insertIntStringRecords(*driver);

  // ("", ints by value), then ("a", ints by value), then ("z", -32768)
  static const unsigned int EXPECTED[] = {10, 6, 7, 3, 1, 5, 2, 8, 9, 4};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));
}

TEST_F(BtrieveDriverTest, CompositeIntStringPartialKeySearch) {
  auto driver = createIntStringDriver(Duplicates);
  insertIntStringRecords(*driver);

  auto key = createIntStringRecord(-1, "");
  ASSERT_EQ(driver->performOperation(0, view(key),
                                     OperationCode::QueryGreaterOrEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 7u);

  ASSERT_EQ(driver->performOperation(0, view(key), OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 7u);

  ASSERT_EQ(driver->performOperation(0, view(key), OperationCode::QueryLess),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 6u);

  key = createIntStringRecord(0, "");
  ASSERT_EQ(driver->performOperation(0, view(key), OperationCode::QueryLess),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);
}

// Applications often pass search buffers with leftover bytes after a
// ZSTRING's terminator, which aren't part of the key.
TEST_F(BtrieveDriverTest, CompositeSearchIgnoresBytesAfterZstringTerminator) {
  auto driver = createIntStringDriver(Duplicates);
  insertIntStringRecords(*driver);

  ASSERT_EQ(
      driver->performOperation(0, view(createIntStringRecord(-1, "a\0ZZZZ", 7)),
                               OperationCode::QueryEqual),
      BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);
}

// A partial key search leaves trailing segments low. Under NullAnySegment a
// zeroed segment matches the null value, but the search key must still
// compare as a value rather than NULL, which matches nothing.
TEST_F(BtrieveDriverTest, NullAnySegmentPartialKeySearch) {
  auto driver = createIntStringDriver(Duplicates | NullAnySegment);
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(-5, "b"))),
            std::make_pair(BtrieveError::Success, 1u));
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(5, "a"))),
            std::make_pair(BtrieveError::Success, 2u));
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(7, "b"))),
            std::make_pair(BtrieveError::Success, 3u));

  auto key = createIntStringRecord(5, "");
  ASSERT_EQ(driver->performOperation(0, view(key),
                                     OperationCode::QueryGreaterOrEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);

  ASSERT_EQ(driver->performOperation(0, view(key), OperationCode::QueryGreater),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);

  ASSERT_EQ(driver->performOperation(0, view(key), OperationCode::QueryLess),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 1u);

  ASSERT_EQ(
      driver->performOperation(0, view(key), OperationCode::QueryLessOrEqual),
      BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 1u);
}

TEST_F(BtrieveDriverTest, NullAllSegmentsAllZeroKeySearch) {
  auto driver = createIntStringDriver(Duplicates | NullAllSegments);
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(-5, "a"))),
            std::make_pair(BtrieveError::Success, 1u));
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(0, "a"))),
            std::make_pair(BtrieveError::Success, 2u));
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(7, "b"))),
            std::make_pair(BtrieveError::Success, 3u));

  auto key = createIntStringRecord(0, "");
  ASSERT_EQ(driver->performOperation(0, view(key),
                                     OperationCode::QueryGreaterOrEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);

  ASSERT_EQ(driver->performOperation(0, view(key), OperationCode::QueryLess),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 1u);
}

// The same applies to a single segment nullable key that isn't a string.
TEST_F(BtrieveDriverTest, NullableIntegerKeySearchWithNullValue) {
  KeyDefinition keyDefinition(0, 2, 0, KeyDataType::Integer,
                              UseExtendedDataType | Duplicates |
                                  NullAllSegments,
                              false, 0, 0, 0, "", std::vector<char>());

  auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
  SqliteDatabase *database = ownedDatabase.get();
  BtrieveDriver driver(std::move(ownedDatabase));
  database
      ->create(_TEXT("unused.db"),
               BtrieveDatabase({Key(&keyDefinition, 1)}, 512, 1,
                               sizeof(IntStringRecordStruct),
                               sizeof(IntStringRecordStruct), 0, 512,
                               RecordType::Fixed, false, 0))
      ->onRecordsComplete();

  ASSERT_EQ(driver.insertRecord(view(createIntStringRecord(-3, "a"))),
            std::make_pair(BtrieveError::Success, 1u));
  ASSERT_EQ(driver.insertRecord(view(createIntStringRecord(4, "b"))),
            std::make_pair(BtrieveError::Success, 2u));

  auto key = createIntStringRecord(0, "");
  key.resize(sizeof(int16_t));
  ASSERT_EQ(driver.performOperation(0, view(key),
                                    OperationCode::QueryGreaterOrEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 2u);

  ASSERT_EQ(driver.performOperation(0, view(key), OperationCode::QueryLess),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 1u);
}

// A unique nullable key can hold any number of null keys, since Btrieve
// doesn't index them.
TEST_F(BtrieveDriverTest, UniqueNullableCompositeKeyAllowsMultipleNulls) {
  auto driver = createIntStringDriver(NullAnySegment);
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(1, ""))),
            std::make_pair(BtrieveError::Success, 1u));
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(2, ""))),
            std::make_pair(BtrieveError::Success, 2u));
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(3, "a"))),
            std::make_pair(BtrieveError::Success, 3u));
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(3, "a"))),
            std::make_pair(BtrieveError::DuplicateKeyValue, 0u));

  // only the indexed key counts
  ASSERT_EQ(driver->getUniqueKeyCount(driver->getKeys()[0]), 1u);
}

// A null key is stored as NULL columns, which != never compares unequal to.
TEST_F(BtrieveDriverTest, NonModifiableNullableKeyCantChangeToOrFromNull) {
  auto driver = createIntStringDriver(Duplicates | NullAllSegments);
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(0, ""))),
            std::make_pair(BtrieveError::Success, 1u));
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(2, "x"))),
            std::make_pair(BtrieveError::Success, 2u));

  ASSERT_EQ(driver->updateRecord(1, view(createIntStringRecord(9, "q"))),
            BtrieveError::NonModifiableKeyValue);
  ASSERT_EQ(driver->updateRecord(2, view(createIntStringRecord(0, ""))),
            BtrieveError::NonModifiableKeyValue);

  // updating a null key to null is no change
  ASSERT_EQ(driver->updateRecord(1, view(createIntStringRecord(0, ""))),
            BtrieveError::Success);
}

// Btrieve leaves a record whose key is null out of the key's index, so key
// traversal never reaches it and Get Equal can't find it.
TEST_F(BtrieveDriverTest, NullAllSegmentsKeysAreNotIndexed) {
  auto driver = createIntStringDriver(Duplicates | NullAllSegments);
  for (auto &record : {std::make_pair(0, ""), std::make_pair(-3, "a"),
                       std::make_pair(0, "a"), std::make_pair(4, "b"),
                       std::make_pair(0, "")}) {
    ASSERT_EQ(driver->insertRecord(view(
                  createIntStringRecord(record.first, record.second))).first,
              BtrieveError::Success);
  }

  // positions 1 and 5 are null, (0, "a") isn't since only one segment is
  static const unsigned int EXPECTED[] = {2, 3, 4};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  ASSERT_EQ(driver->performOperation(0, view(createIntStringRecord(0, "")),
                                     OperationCode::QueryEqual),
            BtrieveError::KeyValueNotFound);

  // records are still there by position
  ASSERT_EQ(driver->getRecordCount(), 5u);
  ASSERT_EQ(driver->getUniqueKeyCount(driver->getKeys()[0]), 3u);
}

TEST_F(BtrieveDriverTest, NullAnySegmentKeysAreNotIndexed) {
  auto driver = createIntStringDriver(Duplicates | NullAnySegment);
  for (auto &record : {std::make_pair(0, "zzz"), std::make_pair(5, ""),
                       std::make_pair(-1, "a"), std::make_pair(5, "a")}) {
    ASSERT_EQ(driver->insertRecord(view(
                  createIntStringRecord(record.first, record.second))).first,
              BtrieveError::Success);
  }

  // (0, "zzz") and (5, "") each have a null segment
  static const unsigned int EXPECTED[] = {3, 4};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  ASSERT_EQ(driver->performOperation(0, view(createIntStringRecord(0, "zzz")),
                                     OperationCode::QueryEqual),
            BtrieveError::KeyValueNotFound);
  ASSERT_EQ(driver->getUniqueKeyCount(driver->getKeys()[0]), 2u);
}

// Reversing direction at the first or last indexed key mustn't pass through
// the null keys, which used to sort first and stop Get Next from continuing.
TEST_F(BtrieveDriverTest, NullKeysDontInterruptChangingDirection) {
  auto driver = createIntStringDriver(Duplicates | NullAllSegments);
  for (auto &record : {std::make_pair(0, ""), std::make_pair(-3, "a"),
                       std::make_pair(4, "b")}) {
    ASSERT_EQ(driver->insertRecord(view(
                  createIntStringRecord(record.first, record.second))).first,
              BtrieveError::Success);
  }

  std::basic_string_view<uint8_t> unused;
  ASSERT_EQ(driver->performOperation(0, unused, OperationCode::QueryLast),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 3u);
  ASSERT_EQ(driver->performOperation(0, unused, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);
  ASSERT_EQ(driver->performOperation(0, unused, OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);

  ASSERT_EQ(driver->performOperation(0, unused, OperationCode::QueryFirst),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);
  ASSERT_EQ(driver->performOperation(0, unused, OperationCode::QueryPrevious),
            BtrieveError::EndOfFile);

  ASSERT_EQ(driver->performOperation(0, unused, OperationCode::QueryFirst),
            BtrieveError::Success);
  ASSERT_EQ(driver->performOperation(0, unused, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 3u);
  ASSERT_EQ(driver->performOperation(0, unused, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);
  ASSERT_EQ(driver->performOperation(0, unused, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 3u);
}

// Get Direct, Insert or Update onto a record whose key is null establishes no
// logical position on that key, since the record isn't in its index.
TEST_F(BtrieveDriverTest, LogicalCurrencySeekOntoNullKey) {
  auto driver = createIntStringDriver(Duplicates | NullAllSegments);
  for (auto &record : {std::make_pair(-3, "a"), std::make_pair(0, ""),
                       std::make_pair(4, "b")}) {
    ASSERT_EQ(driver->insertRecord(view(
                  createIntStringRecord(record.first, record.second))).first,
              BtrieveError::Success);
  }

  std::basic_string_view<uint8_t> unused;
  for (auto operation :
       {OperationCode::QueryNext, OperationCode::QueryPrevious}) {
    ASSERT_EQ(driver->performOperation(0, unused, OperationCode::QueryFirst),
              BtrieveError::Success);

    ASSERT_EQ(driver->logicalCurrencySeek(0, 2), BtrieveError::Success);
    ASSERT_EQ(driver->performOperation(0, unused, operation),
              BtrieveError::InvalidPositioning);
  }

  ASSERT_EQ(driver->logicalCurrencySeek(0, 3), BtrieveError::Success);
  ASSERT_EQ(driver->performOperation(0, unused, OperationCode::QueryPrevious),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 1u);
  ASSERT_EQ(driver->performOperation(0, unused, OperationCode::QueryNext),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 3u);
}

// A ZSTRING key with bytes after its terminator isn't null, since not every
// byte is the null value, so it's indexed as an empty string.
TEST_F(BtrieveDriverTest, ZstringKeyWithBytesAfterTerminatorIsIndexed) {
  KeyDefinition keyDefinition(0, 8, 2, KeyDataType::Zstring,
                              UseExtendedDataType | Duplicates |
                                  NullAllSegments,
                              false, 0, 0, 0, "", std::vector<char>());

  auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
  SqliteDatabase *database = ownedDatabase.get();
  BtrieveDriver driver(std::move(ownedDatabase));
  database
      ->create(_TEXT("unused.db"),
               BtrieveDatabase({Key(&keyDefinition, 1)}, 512, 1,
                               sizeof(IntStringRecordStruct),
                               sizeof(IntStringRecordStruct), 0, 512,
                               RecordType::Fixed, false, 0))
      ->onRecordsComplete();

  ASSERT_EQ(driver.insertRecord(view(createIntStringRecord(1, "\0xy", 3))),
            std::make_pair(BtrieveError::Success, 1u));
  ASSERT_EQ(driver.insertRecord(view(createIntStringRecord(2, ""))),
            std::make_pair(BtrieveError::Success, 2u));
  ASSERT_EQ(driver.insertRecord(view(createIntStringRecord(3, "a"))),
            std::make_pair(BtrieveError::Success, 3u));

  // position 2 is all zero, so null and not indexed
  static const unsigned int EXPECTED[] = {1, 3};
  verifyCompositeOrdering(driver, 0, EXPECTED, std::size(EXPECTED));

  std::vector<uint8_t> key(8, 0);
  ASSERT_EQ(driver.performOperation(0, view(key), OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 1u);
}

// A search key ending partway through a signed integer segment extends the
// sign of its last byte, so a single 0xFF byte searches for -1.
TEST_F(BtrieveDriverTest, CompositeSearchWithTruncatedIntegerSegment) {
  auto driver = createIntStringDriver(Duplicates, /* stringFirst= */ true);
  insertIntStringRecords(*driver);

  // name "a" then the low byte of a
  std::vector<uint8_t> key = {'a', 0, 0, 0, 0, 0, 0, 0, 0xFF};
  ASSERT_EQ(driver->performOperation(0, view(key), OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 2u);

  key.back() = 0x00;
  ASSERT_EQ(driver->performOperation(0, view(key), OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 8u);
}

// The name as an LSTRING: a length byte, then up to 7 characters. The bytes
// past the length are fill, which isn't part of the key.
static std::vector<uint8_t> createIntLstringRecord(int16_t a, const char *name,
                                                   uint8_t fill = 0) {
  auto record = createIntStringRecord(a, "");
  auto *lstring = record.data() + offsetof(IntStringRecordStruct, name);
  memset(lstring + 1, fill, sizeof(IntStringRecordStruct::name) - 1);
  lstring[0] = static_cast<uint8_t>(strlen(name));
  memcpy(lstring + 1, name, strlen(name));
  return record;
}

TEST_F(BtrieveDriverTest, CompositeIntLstringOrdering) {
  auto driver = createIntStringDriver(Duplicates, /* stringFirst= */ false,
                                      KeyDataType::Lstring);
  for (auto &record :
       {createIntLstringRecord(1, ""), createIntLstringRecord(-1, "b"),
        createIntLstringRecord(-1, "", 'z'), createIntLstringRecord(0, "a", 'x'),
        createIntLstringRecord(-1, "a"), createIntLstringRecord(0, "a"),
        createIntLstringRecord(0, "ab")}) {
    ASSERT_EQ(driver->insertRecord(view(record)).first, BtrieveError::Success);
  }

  // (-1, "")3 (-1, "a")5 (-1, "b")2 (0, "a")4 (0, "a")6 (0, "ab")7 (1, "")1
  static const unsigned int EXPECTED[] = {3, 5, 2, 4, 6, 7, 1};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  // the fill after the length isn't compared
  ASSERT_EQ(driver->performOperation(0, view(createIntLstringRecord(0, "a", 'q')),
                                     OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 4u);

  ASSERT_EQ(driver->performOperation(0, view(createIntLstringRecord(-1, "")),
                                     OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 3u);

  ASSERT_EQ(driver->performOperation(0, view(createIntLstringRecord(0, "")),
                                     OperationCode::QueryGreaterOrEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 4u);
}

TEST_F(BtrieveDriverTest, CompositeIntLstringUniqueIgnoresFill) {
  auto driver = createIntStringDriver(0, /* stringFirst= */ false,
                                      KeyDataType::Lstring);
  ASSERT_EQ(driver->insertRecord(view(createIntLstringRecord(-1, "a", 'x'))),
            std::make_pair(BtrieveError::Success, 1u));
  ASSERT_EQ(driver->insertRecord(view(createIntLstringRecord(-1, "a", 'y'))),
            std::make_pair(BtrieveError::DuplicateKeyValue, 0u));
  ASSERT_EQ(driver->insertRecord(view(createIntLstringRecord(1, "a", 'y'))),
            std::make_pair(BtrieveError::Success, 2u));
}

// An ACS on the string segment collates it case insensitively, while the
// integer segment beside it still compares by value.
TEST_F(BtrieveDriverTest, CompositeACSStringThenInteger) {
  auto driver = createIntStringDriver(Duplicates, /* stringFirst= */ true,
                                      KeyDataType::Zstring, upperACS());
  for (auto &record :
       {createIntStringRecord(1, "abc"), createIntStringRecord(-1, "ABD"),
        createIntStringRecord(-5, "Abc"), createIntStringRecord(2, "abd"),
        createIntStringRecord(0, "ab")}) {
    ASSERT_EQ(driver->insertRecord(view(record)).first, BtrieveError::Success);
  }

  // ("AB", 0)5 ("ABC", -5)3 ("ABC", 1)1 ("ABD", -1)2 ("ABD", 2)4
  static const unsigned int EXPECTED[] = {5, 3, 1, 2, 4};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  auto key = createIntStringRecord(1, "aBc");
  // the key buffer is (name, a)
  std::vector<uint8_t> keyData(key.begin() + 2, key.end());
  keyData.insert(keyData.end(), key.begin(), key.begin() + 2);
  ASSERT_EQ(driver->performOperation(0, view(keyData), OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 1u);

  // lowest a for "abc"
  keyData[8] = 0x00;
  keyData[9] = 0x80;
  ASSERT_EQ(driver->performOperation(0, view(keyData),
                                     OperationCode::QueryGreaterOrEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 3u);
}

TEST_F(BtrieveDriverTest, CompositeACSUniqueAcrossCase) {
  auto driver = createIntStringDriver(0, /* stringFirst= */ false,
                                      KeyDataType::Zstring, upperACS());
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(-1, "abc"))),
            std::make_pair(BtrieveError::Success, 1u));
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(-1, "ABC"))),
            std::make_pair(BtrieveError::DuplicateKeyValue, 0u));
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(1, "ABC"))),
            std::make_pair(BtrieveError::Success, 2u));
}

// The ACS maps the LSTRING's characters, not its length byte.
TEST_F(BtrieveDriverTest, CompositeIntACSLstring) {
  auto driver = createIntStringDriver(Duplicates, /* stringFirst= */ false,
                                      KeyDataType::Lstring, upperACS());
  for (auto &record :
       {createIntLstringRecord(-1, "b", 'x'), createIntLstringRecord(-1, "A"),
        createIntLstringRecord(-2, "zz"), createIntLstringRecord(-1, "ab")}) {
    ASSERT_EQ(driver->insertRecord(view(record)).first, BtrieveError::Success);
  }

  // (-2, "ZZ")3 (-1, "A")2 (-1, "AB")4 (-1, "B")1
  static const unsigned int EXPECTED[] = {3, 2, 4, 1};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  ASSERT_EQ(driver->performOperation(0, view(createIntLstringRecord(-1, "aB")),
                                     OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver->getPosition(), 4u);
}

// Creates an in memory database of IntStringRecordStruct records with one key
// made of segments.
static std::unique_ptr<BtrieveDriver> createIntStringDriverWithKey(
    std::vector<KeyDefinition> segments) {
  auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
  SqliteDatabase *database = ownedDatabase.get();
  auto driver = std::make_unique<BtrieveDriver>(std::move(ownedDatabase));
  database
      ->create(_TEXT("unused.db"),
               BtrieveDatabase({Key(segments.data(), segments.size())}, 512, 1,
                               sizeof(IntStringRecordStruct),
                               sizeof(IntStringRecordStruct), 0, 512,
                               RecordType::Fixed, false, 0))
      ->onRecordsComplete();
  return driver;
}

static KeyDefinition intSegment(uint16_t attributes) {
  return KeyDefinition(0, 2, 0, KeyDataType::Integer,
                       UseExtendedDataType | Duplicates | attributes, true, 0,
                       0, 0, "", std::vector<char>());
}

static KeyDefinition stringSegment(uint16_t attributes) {
  return KeyDefinition(0, 8, 2, KeyDataType::Zstring,
                       UseExtendedDataType | Duplicates | attributes, true, 0,
                       0, 0, "", std::vector<char>());
}

// Expects operation with key to find expectedPosition, or fail with
// EndOfFile when it's 0.
static void expectKeyOperation(BtrieveDriver &driver,
                               const std::vector<uint8_t> &key,
                               OperationCode operation,
                               unsigned int expectedPosition) {
  auto error = driver.performOperation(0, view(key), operation);
  if (expectedPosition == 0) {
    EXPECT_EQ(error, BtrieveError::EndOfFile) << "operation " << operation;
    return;
  }
  ASSERT_EQ(error, BtrieveError::Success) << "operation " << operation;
  EXPECT_EQ(driver.getPosition(), expectedPosition)
      << "operation " << operation;
}

// The (name, a) key buffer for a record's values.
static std::vector<uint8_t> stringIntKey(int16_t a, const char *name) {
  auto record = createIntStringRecord(a, name);
  std::vector<uint8_t> key(record.begin() + 2, record.end());
  key.insert(key.end(), record.begin(), record.begin() + 2);
  return key;
}

// A descending key runs from high to low, and Get Greater means later in
// that order, so a lower value.
TEST_F(BtrieveDriverTest, DescendingIntegerKey) {
  auto driver = createIntStringDriverWithKey(
      {KeyDefinition(0, 2, 0, KeyDataType::Integer,
                     UseExtendedDataType | Duplicates | DescendingKeySegment,
                     false, 0, 0, 0, "", std::vector<char>())});
  for (int16_t a : {5, -1, 0, -32768, 7, -1}) {
    ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(a, "x"))).first,
              BtrieveError::Success);
  }

  // duplicates stay in insertion order
  static const unsigned int EXPECTED[] = {5, 1, 3, 2, 6, 4};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  auto key = [](int16_t a) {
    std::vector<uint8_t> key(sizeof(a));
    memcpy(key.data(), &a, sizeof(a));
    return key;
  };
  expectKeyOperation(*driver, key(0), OperationCode::QueryGreater, 2);
  expectKeyOperation(*driver, key(0), OperationCode::QueryGreaterOrEqual, 3);
  expectKeyOperation(*driver, key(0), OperationCode::QueryLess, 1);
  expectKeyOperation(*driver, key(0), OperationCode::QueryLessOrEqual, 3);
  expectKeyOperation(*driver, key(1), OperationCode::QueryGreaterOrEqual, 3);
  expectKeyOperation(*driver, key(1), OperationCode::QueryLessOrEqual, 1);
  expectKeyOperation(*driver, key(-32768), OperationCode::QueryGreater, 0);
  expectKeyOperation(*driver, key(7), OperationCode::QueryLess, 0);

  // change direction through the duplicates
  std::basic_string_view<uint8_t> unused;
  expectKeyOperation(*driver, key(-1), OperationCode::QueryEqual, 2);
  for (auto expected :
       {std::make_pair(OperationCode::QueryNext, 6u),
        std::make_pair(OperationCode::QueryNext, 4u),
        std::make_pair(OperationCode::QueryPrevious, 6u),
        std::make_pair(OperationCode::QueryPrevious, 2u),
        std::make_pair(OperationCode::QueryPrevious, 3u),
        std::make_pair(OperationCode::QueryNext, 2u)}) {
    ASSERT_EQ(driver->performOperation(0, unused, expected.first),
              BtrieveError::Success);
    EXPECT_EQ(driver->getPosition(), expected.second);
  }
}

TEST_F(BtrieveDriverTest, AllDescendingCompositeKey) {
  auto driver = createIntStringDriverWithKey(
      {intSegment(SegmentedKey | DescendingKeySegment),
       stringSegment(DescendingKeySegment)});
  insertIntStringRecords(*driver);

  // the reverse of CompositeIntStringOrdersSignsAndEmptyStrings
  static const unsigned int EXPECTED[] = {5, 9, 1, 8, 3, 2, 7, 6, 4, 10};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  expectKeyOperation(*driver, createIntStringRecord(-1, ""),
                     OperationCode::QueryGreater, 6);
  expectKeyOperation(*driver, createIntStringRecord(-1, "a"),
                     OperationCode::QueryGreaterOrEqual, 2);
  expectKeyOperation(*driver, createIntStringRecord(-1, ""),
                     OperationCode::QueryLess, 2);
  expectKeyOperation(*driver, createIntStringRecord(-1, "b"),
                     OperationCode::QueryLessOrEqual, 3);
}

TEST_F(BtrieveDriverTest, MixedDirectionCompositeKey) {
  auto driver = createIntStringDriverWithKey(
      {intSegment(SegmentedKey), stringSegment(DescendingKeySegment)});
  insertIntStringRecords(*driver);

  // a ascending, then name descending
  static const unsigned int EXPECTED[] = {4, 10, 6, 2, 7, 8, 3, 1, 9, 5};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  expectKeyOperation(*driver, createIntStringRecord(-1, "a"),
                     OperationCode::QueryGreater, 7);
  expectKeyOperation(*driver, createIntStringRecord(-1, "a"),
                     OperationCode::QueryGreaterOrEqual, 2);
  expectKeyOperation(*driver, createIntStringRecord(-1, ""),
                     OperationCode::QueryGreater, 8);
  expectKeyOperation(*driver, createIntStringRecord(-1, "b"),
                     OperationCode::QueryGreaterOrEqual, 2);
  expectKeyOperation(*driver, createIntStringRecord(0, "a"),
                     OperationCode::QueryLess, 7);
  expectKeyOperation(*driver, createIntStringRecord(0, ""),
                     OperationCode::QueryLessOrEqual, 3);
  expectKeyOperation(*driver, createIntStringRecord(0, "b"),
                     OperationCode::QueryLessOrEqual, 7);
  expectKeyOperation(*driver, createIntStringRecord(-32768, "z"),
                     OperationCode::QueryLess, 0);
  expectKeyOperation(*driver, createIntStringRecord(32767, ""),
                     OperationCode::QueryGreater, 0);

  std::basic_string_view<uint8_t> unused;
  expectKeyOperation(*driver, createIntStringRecord(0, "a"),
                     OperationCode::QueryEqual, 8);
  for (auto expected : {std::make_pair(OperationCode::QueryNext, 3u),
                        std::make_pair(OperationCode::QueryPrevious, 8u),
                        std::make_pair(OperationCode::QueryPrevious, 7u),
                        std::make_pair(OperationCode::QueryNext, 8u)}) {
    ASSERT_EQ(driver->performOperation(0, unused, expected.first),
              BtrieveError::Success);
    EXPECT_EQ(driver->getPosition(), expected.second);
  }
}

TEST_F(BtrieveDriverTest, MixedDirectionCompositeKeyLeadingDescending) {
  auto driver = createIntStringDriverWithKey(
      {stringSegment(SegmentedKey | DescendingKeySegment), intSegment(0)});
  insertIntStringRecords(*driver);

  // name descending, then a ascending
  static const unsigned int EXPECTED[] = {4, 2, 8, 9, 10, 6, 7, 3, 1, 5};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  expectKeyOperation(*driver, stringIntKey(255, "a"),
                     OperationCode::QueryGreater, 10);
  expectKeyOperation(*driver, stringIntKey(-32768, ""),
                     OperationCode::QueryLess, 9);
  expectKeyOperation(*driver, stringIntKey(0, "a"),
                     OperationCode::QueryGreaterOrEqual, 8);
  expectKeyOperation(*driver, stringIntKey(0, "z"),
                     OperationCode::QueryLessOrEqual, 4);
  expectKeyOperation(*driver, stringIntKey(-32768, "b"),
                     OperationCode::QueryGreaterOrEqual, 2);
}

// Descending columns are indexed descending, so SQLite reads the key's order
// straight from its index.
TEST_F(BtrieveDriverTest, DescendingSegmentIndex) {
  std::string dbPath = tempPath->getTempPath() + "/DESCENDING.DB";
  KeyDefinition segments[2] = {intSegment(SegmentedKey),
                               stringSegment(DescendingKeySegment)};
  {
    SqliteDatabase database;
    database
        .create(toWideString(dbPath.c_str()).c_str(),
                BtrieveDatabase({Key(segments, 2)}, 512, 1,
                                sizeof(IntStringRecordStruct),
                                sizeof(IntStringRecordStruct), 0, 512,
                                RecordType::Fixed, false, 0))
        ->onRecordsComplete();
  }

  sqlite3 *db;
  ASSERT_EQ(sqlite3_open_v2(dbPath.c_str(), &db, SQLITE_OPEN_READONLY, nullptr),
            SQLITE_OK);
  std::string index;
  ASSERT_EQ(sqlite_exec(db,
                        "SELECT sql FROM sqlite_master WHERE name = "
                        "'key_0_index'",
                        [&](int numResults, char **data, char **columns) {
                          index = data[0];
                        }),
            SQLITE_OK);
  std::string plan;
  ASSERT_EQ(sqlite_exec(db,
                        "EXPLAIN QUERY PLAN SELECT id FROM data_t ORDER BY "
                        "key_0_0 DESC, key_0_1 ASC, id DESC",
                        [&](int numResults, char **data, char **columns) {
                          plan += std::string(data[numResults - 1]) + "\n";
                        }),
            SQLITE_OK);
  sqlite3_close(db);

  EXPECT_EQ(index,
            "CREATE INDEX key_0_index on data_t(key_0_0, key_0_1 DESC)");
  EXPECT_EQ(plan.find("TEMP B-TREE"), std::string::npos) << plan;
}

// A case insensitive segment orders by upper case, so '_' sorts after every
// letter rather than between the upper and lower case ones, and letters that
// differ only in case are duplicates, in insertion order.
TEST_F(BtrieveDriverTest, CaseInsensitiveCompositeKey) {
  auto driver = createIntStringDriverWithKey(
      {intSegment(SegmentedKey), stringSegment(CaseInsensitiveKey)});
  for (auto &record :
       {createIntStringRecord(1, "b"), createIntStringRecord(1, "A"),
        createIntStringRecord(1, "_"), createIntStringRecord(1, "a"),
        createIntStringRecord(-1, "Z"), createIntStringRecord(1, "B")}) {
    ASSERT_EQ(driver->insertRecord(view(record)).first, BtrieveError::Success);
  }

  // (-1, "Z")5 (1, "A")2 (1, "a")4 (1, "b")1 (1, "B")6 (1, "_")3
  static const unsigned int EXPECTED[] = {5, 2, 4, 1, 6, 3};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  expectKeyOperation(*driver, createIntStringRecord(1, "B"),
                     OperationCode::QueryEqual, 1);
  expectKeyOperation(*driver, createIntStringRecord(1, "a"),
                     OperationCode::QueryGreater, 1);
  expectKeyOperation(*driver, createIntStringRecord(1, "Z"),
                     OperationCode::QueryGreater, 3);
  expectKeyOperation(*driver, createIntStringRecord(1, "c"),
                     OperationCode::QueryLess, 6);
}

TEST_F(BtrieveDriverTest, CaseInsensitiveUniqueKey) {
  auto driver = createIntStringDriverWithKey({KeyDefinition(
      0, 8, 2, KeyDataType::Zstring, UseExtendedDataType | CaseInsensitiveKey,
      false, 0, 0, 0, "", std::vector<char>())});

  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(1, "Sysop"))),
            std::make_pair(BtrieveError::Success, 1u));
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(2, "SYSOP"))),
            std::make_pair(BtrieveError::DuplicateKeyValue, 0u));
  ASSERT_EQ(driver->insertRecord(view(createIntStringRecord(2, "Sysop2"))),
            std::make_pair(BtrieveError::Success, 2u));
}

// A .DAT key with NOCASE_KEY converts to a case insensitive key: MBBSEMU.DAT
// key 0 holds "Sysop" in every record.
TEST_F(BtrieveDriverTest, ConvertsCaseInsensitiveKey) {
  auto dat = tempPath->copyToTempPath("assets/MBBSEMU.DAT");
  {
    // key 0's attributes are at 0x118, see
    // BtrieveDatabase.LoadsCaseInsensitiveKeyWithoutACS
    std::fstream file(std::filesystem::path(dat),
                      std::ios::in | std::ios::out | std::ios::binary);
    file.seekp(0x119);
    file.put(0x05);
  }

  BtrieveDriver driver(std::make_unique<SqliteDatabase>());
  ASSERT_EQ(driver.open(dat.c_str()), BtrieveError::Success);

  std::vector<uint8_t> key(32, 0);
  memcpy(key.data(), "SYSOP", 5);
  ASSERT_EQ(driver.performOperation(0, view(key), OperationCode::QueryEqual),
            BtrieveError::Success);
  ASSERT_EQ(driver.getPosition(), 1u);
}

typedef std::vector<std::vector<uint8_t>> KeyValues;

static const size_t TYPED_RECORD_LENGTH = 16;

// Creates a database of 16 byte records keyed by their first length bytes, a
// unique key of type, and inserts values, which are in Btrieve's order for
// type, in reverse. Expects key traversal and every range search to follow
// that order.
static std::unique_ptr<BtrieveDriver> verifyKeyTypeOrder(
    KeyDataType type, uint16_t length, const KeyValues &ordered) {
  KeyDefinition keyDefinition(0, length, 0, type, UseExtendedDataType, false,
                              0, 0, 0, "", std::vector<char>());
  auto ownedDatabase = std::make_unique<SqliteDatabase>(SQLITE_OPEN_MEMORY);
  SqliteDatabase *database = ownedDatabase.get();
  auto driver = std::make_unique<BtrieveDriver>(std::move(ownedDatabase));
  database
      ->create(_TEXT("unused.db"),
               BtrieveDatabase({Key(&keyDefinition, 1)}, 512, 1,
                               TYPED_RECORD_LENGTH, TYPED_RECORD_LENGTH, 0, 512,
                               RecordType::Fixed, false, 0))
      ->onRecordsComplete();

  // ordered[i] is at position n - i
  const unsigned int n = ordered.size();
  for (unsigned int i = n; i-- > 0;) {
    std::vector<uint8_t> record(TYPED_RECORD_LENGTH, 0);
    std::copy(ordered[i].begin(), ordered[i].end(), record.begin());
    EXPECT_EQ(driver->insertRecord(view(record)),
              std::make_pair(BtrieveError::Success, n - i))
        << "type " << type << " value " << i;
  }

  std::vector<unsigned int> expected;
  for (unsigned int i = 0; i < n; ++i) {
    expected.push_back(n - i);
  }
  verifyCompositeOrdering(*driver, 0, expected.data(), expected.size());

  for (unsigned int i = 0; i < n; ++i) {
    SCOPED_TRACE("type " + std::to_string(type) + " value " +
                 std::to_string(i));
    expectKeyOperation(*driver, ordered[i], OperationCode::QueryEqual, n - i);
    expectKeyOperation(*driver, ordered[i], OperationCode::QueryGreater,
                       i + 1 < n ? n - i - 1 : 0);
    expectKeyOperation(*driver, ordered[i], OperationCode::QueryLess,
                       i > 0 ? n - i + 1 : 0);
  }
  return driver;
}

// Expects key, a different encoding of an inserted value, to find the record
// at position.
static void expectSameKey(BtrieveDriver &driver,
                          const std::vector<uint8_t> &key,
                          unsigned int position) {
  expectKeyOperation(driver, key, OperationCode::QueryEqual, position);
}

static std::vector<uint8_t> date(uint16_t year, uint8_t month, uint8_t day) {
  return {day, month, static_cast<uint8_t>(year),
          static_cast<uint8_t>(year >> 8)};
}

static std::vector<uint8_t> timeOfDay(uint8_t hours, uint8_t minutes,
                                      uint8_t seconds, uint8_t hundredths) {
  return {hundredths, seconds, minutes, hours};
}

// Packs digits, then a sign nibble, as DECIMAL BCD, left padded with zeros to
// length bytes.
static std::vector<uint8_t> packedDecimal(const char *digits, uint8_t sign,
                                          size_t length) {
  std::string nibbles(length * 2 - 1 - strlen(digits), '0');
  nibbles += digits;
  std::vector<uint8_t> bytes;
  for (size_t i = 0; i < nibbles.size(); i += 2) {
    const uint8_t high = nibbles[i] - '0';
    const uint8_t low = i + 1 < nibbles.size() ? nibbles[i + 1] - '0' : sign;
    bytes.push_back(high << 4 | low);
  }
  return bytes;
}

static std::vector<uint8_t> ascii(const char *value) {
  return std::vector<uint8_t>(value, value + strlen(value));
}

static std::vector<uint8_t> littleEndian(uint64_t value, size_t length) {
  std::vector<uint8_t> bytes;
  for (size_t i = 0; i < length; ++i) {
    bytes.push_back(static_cast<uint8_t>(value >> (i * 8)));
  }
  return bytes;
}

// value as a Microsoft Binary Format float of length 4 or 8 bytes: the
// mantissa (with the sign in its top bit) then an exponent biased by 128,
// where the mantissa is 0.1mmm in binary.
static std::vector<uint8_t> bfloat(double value, size_t length) {
  std::vector<uint8_t> bytes(length, 0);
  if (value == 0) {
    return bytes;
  }

  int exponent;
  const double fraction = frexp(fabs(value), &exponent);  // [0.5, 1)
  const unsigned int mantissaBits = (length - 1) * 8 - 1;
  const uint64_t mantissa =
      static_cast<uint64_t>(ldexp(fraction * 2 - 1, mantissaBits));
  bytes = littleEndian(mantissa, length - 1);
  if (value < 0) {
    bytes[length - 2] |= 0x80;
  }
  bytes.push_back(static_cast<uint8_t>(exponent + 128));
  return bytes;
}

// DATE and TIME compare by their most significant field, the last bytes.
TEST_F(BtrieveDriverTest, DateAndTimeKeyOrder) {
  verifyKeyTypeOrder(KeyDataType::Date, 4,
                     {date(1999, 12, 31), date(2000, 1, 1), date(2000, 1, 2),
                      date(2000, 2, 1), date(2001, 1, 1), date(2024, 7, 15)});
  verifyKeyTypeOrder(KeyDataType::Time, 4,
                     {timeOfDay(0, 0, 0, 99), timeOfDay(0, 0, 1, 0),
                      timeOfDay(0, 1, 0, 0), timeOfDay(1, 0, 0, 0),
                      timeOfDay(23, 59, 59, 99)});
}

TEST_F(BtrieveDriverTest, DecimalKeyOrder) {
  for (auto type : {KeyDataType::Decimal, KeyDataType::Money}) {
    auto driver = verifyKeyTypeOrder(
        type, 3,
        {packedDecimal("12345", 0xD, 3), packedDecimal("100", 0xD, 3),
         packedDecimal("1", 0xD, 3), packedDecimal("0", 0xF, 3),
         packedDecimal("1", 0xF, 3), packedDecimal("99", 0xF, 3),
         packedDecimal("12345", 0xF, 3)});

    // 0xC is positive too, and negative zero is zero
    expectSameKey(*driver, packedDecimal("1", 0xC, 3), 3);
    expectSameKey(*driver, packedDecimal("0", 0xD, 3), 4);
  }
}

// 12 bytes holds 23 digits, too many for an INTEGER.
TEST_F(BtrieveDriverTest, LongDecimalKeyOrder) {
  auto driver = verifyKeyTypeOrder(
      KeyDataType::Decimal, 12,
      {packedDecimal("99999999999999999999999", 0xD, 12),
       packedDecimal("10000000000000000000000", 0xD, 12),
       packedDecimal("2", 0xD, 12), packedDecimal("1", 0xD, 12),
       packedDecimal("0", 0xF, 12), packedDecimal("1", 0xF, 12),
       packedDecimal("10000000000000000000000", 0xF, 12),
       packedDecimal("99999999999999999999999", 0xF, 12)});

  expectSameKey(*driver, packedDecimal("0", 0xD, 12), 4);
}

TEST_F(BtrieveDriverTest, NumericKeyOrder) {
  // the last digit's overpunch: '}' and 'J' to 'R' negative, '{' and 'A' to
  // 'I' or a plain digit positive
  auto driver = verifyKeyTypeOrder(
      KeyDataType::Numeric, 4,
      {ascii("012L"), ascii("001}"), ascii("000J"), ascii("0000"),
       ascii("0001"), ascii("0012"), ascii("123{"), ascii("9999")});

  expectSameKey(*driver, ascii("000A"), 4);
  expectSameKey(*driver, ascii("000}"), 5);
  // leading spaces read as zeros
  expectSameKey(*driver, ascii("  12"), 3);
}

TEST_F(BtrieveDriverTest, LongNumericKeyOrder) {
  verifyKeyTypeOrder(KeyDataType::Numeric, 16,
                     {ascii("999999999999999R"), ascii("000000000000001J"),
                      ascii("0000000000000000"), ascii("0000000000000001"),
                      ascii("999999999999999I")});
}

TEST_F(BtrieveDriverTest, NumericSAAndSTSKeyOrder) {
  // 'p' to 'y' negative, 'P' to 'Y' or a plain digit positive
  auto driver = verifyKeyTypeOrder(
      KeyDataType::NumericSA, 3,
      {ascii("01q"), ascii("00q"), ascii("000"), ascii("00Q"), ascii("011")});
  expectSameKey(*driver, ascii("001"), 2);
  expectSameKey(*driver, ascii("00p"), 3);

  // a separate trailing sign
  driver = verifyKeyTypeOrder(KeyDataType::NumericSTS, 4,
                              {ascii("123-"), ascii("001-"), ascii("000+"),
                               ascii("001+"), ascii("123+")});
  expectSameKey(*driver, ascii("000-"), 3);
}

TEST_F(BtrieveDriverTest, BfloatKeyOrder) {
  for (size_t length : {4, 8}) {
    KeyValues ordered;
    for (double value : {-1e6, -1000.5, -2.0, -1.0, -0.5, 0.0, 0.25, 1.0, 1.5,
                         3.0, 1e6}) {
      ordered.push_back(bfloat(value, length));
    }
    verifyKeyTypeOrder(KeyDataType::Bfloat, length, ordered);
  }

  // 1.0, then 1.0 plus the lowest of 55 mantissa bits, which a double can't
  // hold
  ASSERT_EQ(bfloat(1.0, 8),
            std::vector<uint8_t>({0, 0, 0, 0, 0, 0, 0, 0x81}));
  verifyKeyTypeOrder(KeyDataType::Bfloat, 8,
                     {bfloat(1.0, 8), {1, 0, 0, 0, 0, 0, 0, 0x81}});
}

// 8 byte unsigned values from 2^63 up don't fit SQLite's signed INTEGER.
TEST_F(BtrieveDriverTest, EightByteUnsignedKeyOrder) {
  const KeyValues ordered = {
      littleEndian(0, 8), littleEndian(1, 8),
      littleEndian(0x7FFFFFFFFFFFFFFF, 8), littleEndian(0x8000000000000000, 8),
      littleEndian(0xFFFFFFFFFFFFFFFF, 8)};
  for (auto type : {KeyDataType::UnsignedBinary, KeyDataType::Unsigned,
                    KeyDataType::OldBinary, KeyDataType::Timestamp}) {
    verifyKeyTypeOrder(type, 8, ordered);
  }
}

TEST_F(BtrieveDriverTest, CurrencyKeyOrder) {
  verifyKeyTypeOrder(KeyDataType::Currency, 8,
                     {littleEndian(0x8000000000000000, 8),
                      littleEndian(-1, 8), littleEndian(0, 8),
                      littleEndian(1, 8),
                      littleEndian(0x7FFFFFFFFFFFFFFF, 8)});
}

// A 16 byte record with a null indicator at 0, then a ZSTRING name at 1.
static std::vector<uint8_t> createNullableNameRecord(uint8_t indicator,
                                                     const char *name) {
  std::vector<uint8_t> record(TYPED_RECORD_LENGTH, 0);
  record[0] = indicator;
  memcpy(record.data() + 1, name, strlen(name));
  return record;
}

// Creates a database of createNullableNameRecord records keyed by
// (indicator, name), with indicatorAttributes on the indicator.
static std::unique_ptr<BtrieveDriver> createNullableNameDriver(
    uint16_t keyAttributes, uint16_t indicatorAttributes,
    const std::wstring &path = _TEXT("unused.db")) {
  KeyDefinition segments[2] = {
      KeyDefinition(0, 1, 0, KeyDataType::NullIndicator,
                    UseExtendedDataType | SegmentedKey | keyAttributes |
                        indicatorAttributes,
                    true, 0, 0, 0, "", std::vector<char>()),
      KeyDefinition(0, 8, 1, KeyDataType::Zstring,
                    UseExtendedDataType | keyAttributes, false, 0, 1, 0, "",
                    std::vector<char>())};

  auto ownedDatabase = std::make_unique<SqliteDatabase>(
      path == _TEXT("unused.db") ? SQLITE_OPEN_MEMORY : 0);
  SqliteDatabase *database = ownedDatabase.get();
  auto driver = std::make_unique<BtrieveDriver>(std::move(ownedDatabase));
  database
      ->create(path.c_str(),
               BtrieveDatabase({Key(segments, 2)}, 512, 1,
                               TYPED_RECORD_LENGTH, TYPED_RECORD_LENGTH, 0, 512,
                               RecordType::Fixed, false, 0))
      ->onRecordsComplete();
  return driver;
}

static void insertNullableNameRecords(BtrieveDriver &driver) {
  unsigned int position = 1;
  for (auto &record :
       {createNullableNameRecord(0, "b"), createNullableNameRecord(1, "zz"),
        createNullableNameRecord(0, "a"), createNullableNameRecord(5, "a"),
        createNullableNameRecord(0, "")}) {
    ASSERT_EQ(driver.insertRecord(view(record)),
              std::make_pair(BtrieveError::Success, position++));
  }
}

// True nulls sort after values on an ascending indicator, together as
// duplicates whatever their field holds. A search for a null, with any
// non-zero indicator, finds the group.
TEST_F(BtrieveDriverTest, TrueNullsSortAfterValues) {
  auto driver = createNullableNameDriver(Duplicates, 0);
  insertNullableNameRecords(*driver);

  // ("")5 ("a")3 ("b")1, then the nulls 2 and 4
  static const unsigned int EXPECTED[] = {5, 3, 1, 2, 4};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  auto null = createNullableNameRecord(9, "q");
  expectKeyOperation(*driver, null, OperationCode::QueryEqual, 2);
  expectKeyOperation(*driver, null, OperationCode::QueryGreaterOrEqual, 2);
  expectKeyOperation(*driver, null, OperationCode::QueryLessOrEqual, 4);
  expectKeyOperation(*driver, null, OperationCode::QueryGreater, 0);
  expectKeyOperation(*driver, null, OperationCode::QueryLess, 1);

  expectKeyOperation(*driver, createNullableNameRecord(0, "b"),
                     OperationCode::QueryGreater, 2);
  ASSERT_EQ(driver->performOperation(0, view(createNullableNameRecord(0, "c")),
                                     OperationCode::QueryEqual),
            BtrieveError::KeyValueNotFound);
}

// A descending indicator puts true nulls first.
TEST_F(BtrieveDriverTest, DescendingNullIndicatorSortsTrueNullsFirst) {
  auto driver = createNullableNameDriver(Duplicates, DescendingKeySegment);
  insertNullableNameRecords(*driver);

  static const unsigned int EXPECTED[] = {2, 4, 5, 3, 1};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  auto null = createNullableNameRecord(1, "");
  expectKeyOperation(*driver, null, OperationCode::QueryGreater, 5);
  expectKeyOperation(*driver, null, OperationCode::QueryLess, 0);
}

// DISTINCT (0x400) keeps each non-zero indicator its own group of nulls.
TEST_F(BtrieveDriverTest, DistinctNullIndicator) {
  auto driver = createNullableNameDriver(Duplicates, CaseInsensitiveKey);
  for (auto &record :
       {createNullableNameRecord(18, "x"), createNullableNameRecord(0, "a"),
        createNullableNameRecord(17, "y"), createNullableNameRecord(18, "z")}) {
    ASSERT_EQ(driver->insertRecord(view(record)).first, BtrieveError::Success);
  }

  static const unsigned int EXPECTED[] = {2, 3, 1, 4};
  verifyCompositeOrdering(*driver, 0, EXPECTED, std::size(EXPECTED));

  expectKeyOperation(*driver, createNullableNameRecord(18, ""),
                     OperationCode::QueryEqual, 1);
  expectKeyOperation(*driver, createNullableNameRecord(17, ""),
                     OperationCode::QueryEqual, 3);
  ASSERT_EQ(driver->performOperation(0, view(createNullableNameRecord(19, "")),
                                     OperationCode::QueryEqual),
            BtrieveError::KeyValueNotFound);
}

// True nulls aren't equal to each other, so a unique key holds any number,
// while values stay unique.
TEST_F(BtrieveDriverTest, UniqueKeyHoldsTrueNulls) {
  std::string dbPath = tempPath->getTempPath() + "/TRUENULL.DB";
  {
    auto driver = createNullableNameDriver(Modifiable, 0,
                                           toWideString(dbPath.c_str()));
    ASSERT_EQ(driver->insertRecord(view(createNullableNameRecord(1, "a"))),
              std::make_pair(BtrieveError::Success, 1u));
    ASSERT_EQ(driver->insertRecord(view(createNullableNameRecord(1, "a"))),
              std::make_pair(BtrieveError::Success, 2u));
    ASSERT_EQ(driver->insertRecord(view(createNullableNameRecord(0, "a"))),
              std::make_pair(BtrieveError::Success, 3u));
    ASSERT_EQ(driver->insertRecord(view(createNullableNameRecord(0, "a"))),
              std::make_pair(BtrieveError::DuplicateKeyValue, 0u));
    ASSERT_EQ(driver->updateRecord(1, view(createNullableNameRecord(0, "a"))),
              BtrieveError::DuplicateKeyValue);
    ASSERT_EQ(driver->updateRecord(1, view(createNullableNameRecord(0, "b"))),
              BtrieveError::Success);

    // each null counts as its own value
    ASSERT_EQ(driver->getUniqueKeyCount(driver->getKeys()[0]), 3u);
  }

  sqlite3 *db;
  ASSERT_EQ(sqlite3_open_v2(dbPath.c_str(), &db, SQLITE_OPEN_READONLY, nullptr),
            SQLITE_OK);
  std::vector<std::string> indices;
  ASSERT_EQ(sqlite_exec(db,
                        "SELECT sql FROM sqlite_master WHERE type = 'index' "
                        "AND tbl_name = 'data_t' ORDER BY name",
                        [&](int numResults, char **data, char **columns) {
                          indices.push_back(data[0]);
                        }),
            SQLITE_OK);
  sqlite3_close(db);

  EXPECT_EQ(indices,
            std::vector<std::string>(
                {"CREATE INDEX key_0_index on data_t(key_0_0, key_0_1)",
                 "CREATE UNIQUE INDEX key_0_unique on data_t(key_0_0, "
                 "key_0_1) WHERE key_0_0 = 0"}));
}

TEST(BtrieveDriver, BackupPathForAppendsBtrieveExtension) {
  auto expect = [](const wchar_t *btrieveFile, const wchar_t *backup) {
    EXPECT_EQ(backupPathFor(btrieveFile), std::filesystem::path(backup));
  };
  expect(L"DIR/NAME.DAT", L"DIR/NAME.DAT.btrieve");
  expect(L"DIR/NAME.dat", L"DIR/NAME.dat.btrieve");
  expect(L"DIR/NAME.MST", L"DIR/NAME.MST.btrieve");
  expect(L"DIR/NAME", L"DIR/NAME.btrieve");
}
