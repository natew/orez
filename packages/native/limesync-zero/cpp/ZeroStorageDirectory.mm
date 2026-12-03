#import <Foundation/Foundation.h>

#include "ZeroStorageDirectory.hpp"
#include <stdexcept>

namespace margelo::nitro::limesync {

std::string zeroStorageDirectory() {
  @autoreleasepool {
    NSFileManager *files = NSFileManager.defaultManager;
    NSError *error = nil;
    NSURL *support = [files URLForDirectory:NSApplicationSupportDirectory
                                    inDomain:NSUserDomainMask
                           appropriateForURL:nil
                                      create:YES
                                       error:&error];
#if TARGET_OS_OSX
    NSString *home = NSProcessInfo.processInfo.environment[@"PEACH_APP_HOME"];
    if (home.length) {
      support = [[NSURL fileURLWithPath:home isDirectory:YES]
          URLByAppendingPathComponent:@"Library/Application Support" isDirectory:YES];
    }
    NSString *bundle = NSBundle.mainBundle.bundleIdentifier ?: NSProcessInfo.processInfo.processName;
    support = [support URLByAppendingPathComponent:bundle isDirectory:YES];
#endif
    NSURL *parent = [support URLByAppendingPathComponent:@"One" isDirectory:YES];
    NSURL *directory = [parent URLByAppendingPathComponent:@"zero" isDirectory:YES];
    NSNumber *excludedFromBackup = nil;
    if (support == nil ||
        ![files createDirectoryAtURL:directory
          withIntermediateDirectories:YES attributes:nil error:&error] ||
        ![directory getResourceValue:&excludedFromBackup
          forKey:NSURLIsExcludedFromBackupKey error:&error] ||
        (!excludedFromBackup.boolValue &&
         ![directory setResourceValue:@YES forKey:NSURLIsExcludedFromBackupKey error:&error])) {
      throw std::runtime_error(std::string("E_ZERO_STORAGE_OPEN: ") +
                               error.localizedDescription.UTF8String);
    }
    return directory.fileSystemRepresentation;
  }
}

}  // namespace margelo::nitro::limesync
