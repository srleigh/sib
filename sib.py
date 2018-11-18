# Expected to be run periodically at the root of the folder to backup


import os
import hashlib
import json
import gzip
import shutil


# Read through directory tree and extract state
allDirs = []
allFiles = {}

for root, dirs, files, in os.walk('./test/'):
    for d in dirs:
        allDirs.append(str(os.path.join(root, d)))

    for f in files:
        fullFilePath = os.path.join(root, f)
        h = hashlib.sha256()
        with open(fullFilePath, 'rb') as fileToHash:
            with gzip.open('./.sib/temp.gz', 'wb') as tempZip:
                shutil.copyfileobj(fileToHash, tempZip)
                            
        with gzip.open('./.sib/temp.gz', 'rb') as tempZip:
            h.update(tempZip.read())
        os.rename('./.sib/temp.gz', './.sib/' + str(h.hexdigest()))
        allFiles[str(os.path.join(root, f))] = h.hexdigest()

print(allDirs)        
print("")
print(allFiles)


# Save tree as file
with open('./.sib/tree.json' ,'w') as f:
    f.write(json.dumps(allDirs))
with open('./.sib/fileHashes.json', 'w') as f:
    f.write(json.dumps(allFiles))
    
