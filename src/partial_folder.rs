use log::{debug, error};
use serde::{Deserialize, Serialize};
use std::path::Path;

/// Keep track of partial folder for downloading and checkout
#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct PartialFolder {
    pub download: String,
    pub checkout: String,
}

impl PartialFolder {
    pub fn new() -> PartialFolder {
        PartialFolder {
            download: String::new(),
            checkout: String::new(),
        }
    }

    pub fn save(&self, sync_path: &Path) {
        let path = Path::new(sync_path.clone()).join(".sib/partialFolder.json");
        let _ = crate::util::write_to_json(&self, &path);
    }

    pub fn load(sync_path: &Path) -> PartialFolder {
        let path = Path::new(sync_path.clone()).join(".sib/partialFolder.json");
        if !path.exists() {
            debug!("No partialFolder.json found.  Using empty.");
            return PartialFolder::new();
        }
        if let Ok(partial_folder) = crate::util::read_from_json(&path) {
            return partial_folder;
        }
        error!("Could not open partialFolder.json file.  Using empty.");
        PartialFolder::new()
    }
}
