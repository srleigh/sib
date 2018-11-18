# Expected to be run periodically at the root of the folder to backup

import os

allDirs = []
allFiles = {}

for root, dirs, files, in os.walk('.'):
    for d in dirs:
        allDirs.append(str(os.path.join(root, d)))

print(allDirs)        
        
