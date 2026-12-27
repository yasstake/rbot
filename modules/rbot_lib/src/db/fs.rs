// Copyright(c) 2022. yasstake. All rights reserved.

use std::fs;
use std::path::PathBuf;
use std::sync::Mutex;
use directories::ProjectDirs;
use once_cell::sync::Lazy;
use pyo3::pyfunction;

use crate::common::env_rbot_db_root;

const BASE_DIR_NAME: &str = "RUSTYBOT_DATA";

#[pyfunction]
pub fn get_data_root() -> String {
    DB_ROOT.lock().unwrap().to_string()
}

#[pyfunction]
pub fn set_data_root(path: &str) {
    let mut root_path = DB_ROOT.lock().unwrap();
    let path = PathBuf::from(&path);
    let path = path.join(BASE_DIR_NAME);

    *root_path = path.to_str().unwrap().to_string();
}

pub static DB_ROOT: Lazy<Mutex<String>> = Lazy::new(|| Mutex::new({
    let path = if let Ok(path) = env_rbot_db_root() {
        path
    } else {
        project_dir()        
    };

    let path = PathBuf::from(&path);
    let path = path.join(BASE_DIR_NAME);

    path.to_str().unwrap().to_string()
}));


#[pyfunction]
pub fn __delete_data_root() {
    let path = get_data_root();
    let path = PathBuf::from(&path);

    if ! path.ends_with(BASE_DIR_NAME) {
        return;
    }

    if path.exists() {
        fs::remove_dir_all(&path).unwrap();
    }
}


pub fn project_dir() -> String {
    let proj_dir = ProjectDirs::from("net", "takibi", "rbot").unwrap();

    proj_dir.data_dir().to_str().unwrap().to_string()
}



fn market_dir(data_root: &str, exchange_name: &str, category: &str, symbol: &str, production: bool) -> PathBuf {
    PathBuf::from(data_root)
        .join(exchange_name)
        .join(category)
        .join(symbol)
        .join(if production { "PRODUCTION" } else { "TEST" })
}

pub fn db_path_root(exchange_name: &str, category: &str, symbol: &str, production: bool) -> PathBuf {
    let db_root = market_dir(&get_data_root(), exchange_name, category, symbol, production);

    let _ = fs::create_dir_all(&db_root);

    db_root
}

pub fn db_full_path(exchange_name: &str, category: &str, symbol: &str, production: bool) -> PathBuf {
    let db_path_root = db_path_root(exchange_name, category, symbol, production);

    let db_name = format!("{}-{}.db", category, symbol);
    
    

    db_path_root.join(db_name)
}


#[cfg(test)]
mod test_fs {
    use super::*;
    #[test]
    fn test_project_dir() {
        let path = project_dir();
        let path = PathBuf::from(path);

        let db_name = path.join(".db");

        println!("{:?}", db_name);
    }

    #[test]
    fn test_market_dir() {
        // Only builds the path. db_path_root would create it in the user's data folder.
        let path = |production| market_dir("root", "bybit", "linear", "BTCUSDT", production);
        let market = PathBuf::from("root").join("bybit").join("linear").join("BTCUSDT");

        assert_eq!(path(true), market.join("PRODUCTION"));
        assert_eq!(path(false), market.join("TEST"));
    }
}
