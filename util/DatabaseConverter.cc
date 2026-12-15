#include "btrieve/BtrieveDriver.h"
#include "btrieve/BtrieveException.h"
#include "btrieve/SqliteDatabase.h"
#include "btrieve/Text.h"

int main(int argc, const char **argv) {
  for (int i = 1; i < argc; ++i) {
    printf("Opening %s\n", argv[i]);

    btrieve::BtrieveDriver driver(std::make_unique<btrieve::SqliteDatabase>());
    try {
      btrieve::BtrieveError error =
          driver.open(btrieve::toWideString(argv[i]).c_str());
      if (error != btrieve::BtrieveError::Success) {
        fprintf(stderr, "Failed to open %s: %s (%d)\n", argv[i],
                btrieve::errorToString(error), error);
      } else if (const auto &conversion = driver.getLastConversion()) {
        printf("Converted %s in place (%u records, backup %s)\n", argv[i],
               conversion->recordCount,
               btrieve::toStdString(conversion->backupPath).c_str());
      } else {
        printf("Successfully opened %s\n", argv[i]);
      }
    } catch (btrieve::BtrieveException &ex) {
      fprintf(stderr, "Error while parsing %s: %s\n", argv[i],
              ex.getErrorMessage().c_str());
    }
  }
}