// Copyright(c) 2022-4. yasstake. All rights reserved.
// ABSOLUTELY NO WARRANTY.

use directories::UserDirs;
use env_file_reader::{self, read_file};
use std::env::{self, VarError};
use std::sync::atomic::{AtomicBool, Ordering};

use pyo3::{
    ffi::c_str, types::{PyAnyMethods, PyModule}, Python
};

use super::{SecretString, ExchangeConfig};

const RBOT_MULTICAST_ADDR: &str = "224.0.0.51";
const DEFAULT_MULTICAST_PORT: i64 = 3001;

/// Get the root directory of the rbot database.
pub fn env_rbot_db_root() -> Result<String, VarError> {
    std::env::var("RBOT_DB_ROOT")
}

/// Whether this process may use public data only: it reads no API keys and sends no real orders.
///
/// Once `RBOT_PUBLIC_ONLY` was seen, removing it changes nothing. `import rbot` calls this, so that a
/// strategy cannot undo what the process was started with. It is no protection from hostile code, which
/// can start another process.
pub fn public_only() -> bool {
    static SEEN: AtomicBool = AtomicBool::new(false);
    if env::var_os("RBOT_PUBLIC_ONLY").is_some() {
        SEEN.store(true, Ordering::Relaxed);
    }
    SEEN.load(Ordering::Relaxed)
}

/// Every path to a real order or cancel calls this before it does anything else.
pub fn refuse_if_public_only(what: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !public_only(),
        "{what} refused: RBOT_PUBLIC_ONLY was set for this process, so it may only use public data and simulate orders"
    );
    Ok(())
}

const RBOT_ENV_FILE: &str = ".rusty-bot/.env";
const API_KEY: &str = "API_KEY";
const API_SECRET: &str = "API_SECRET";

fn env_reader(exchange_name: &str, key: &str) -> String {
    let exchange_name = exchange_name.to_uppercase();

    if let Ok(v) = env::var(format!("{}_{}", exchange_name, key)) {
        v
    } else {
        "".to_string()
    }
}

fn test_extension(production: bool) -> String {
    if production {
        "".to_string()
    } else {
        "_TEST".to_string()
    }
}

fn dot_env_reader(exchange_name: &str, production: bool, key: &str) -> String {
    let exchange_name = exchange_name.to_uppercase();

    let user_dir = UserDirs::new().unwrap();
    let home_dir = user_dir.home_dir();

    let env_file = home_dir.join(RBOT_ENV_FILE);

    // if not file exist. return env file
    if !env_file.exists() {
        log::warn!("env file[{}] not found. read from environment variable.", env_file.display());
        return env_reader(&exchange_name, key);
    }

    let variables = read_file(&env_file);

    if variables.is_err() {
        log::error!("env file[{}] read error. read from environment variable.", env_file.display());
        return "".to_string();
    }

    let variables = variables.unwrap();

    let key = format!("{}_{}{}", exchange_name, key, test_extension(production));
    let value = variables.get(&key);

    if value.is_none() {
        log::error!("key [{}] is not found", key);
        return "".to_string();
    }

    value.unwrap().clone()
}

/// Everything in the file that holds the API keys, to keep them out of logs. Empty without such a file,
/// and in a process that must not read keys.
pub fn env_file_values() -> Vec<(String, String)> {
    if public_only() {
        return vec![];
    }
    let Some(file) = UserDirs::new().map(|dirs| dirs.home_dir().join(RBOT_ENV_FILE)).filter(|file| file.exists()) else {
        return vec![];
    };
    match read_file(&file) {
        Ok(values) => values.into_iter().collect(),
        Err(_) => {
            log::warn!("env file[{}] read error. Its keys are not masked in run records.", file.display());
            vec![]
        }
    }
}

pub fn env_api_key(exchange_name: &str, production: bool) -> SecretString {
    if public_only() {
        return SecretString::new("");
    }
    let exchange_name = exchange_name.to_uppercase();

    let key = dot_env_reader(&exchange_name, production, API_KEY);

    if key.is_empty() {
        println!(
            "API KEY environment variable [{}_API_KEY{}] is not set",
            exchange_name,
            test_extension(production)
        );
        log::warn!(
            "API KEY environment variable [{}_API_KEY{}] is not set",
            exchange_name,
            test_extension(production)
        );
    }

    SecretString::new(&key)
}

pub fn env_api_secret(exchange_name: &str, production: bool) -> SecretString {
    if public_only() {
        return SecretString::new("");
    }
    let exchange_name = exchange_name.to_uppercase();

    let secret = &dot_env_reader(&exchange_name, production, API_SECRET);

    if secret.is_empty() {
        println!(
            "API SECRET environment variable [{}_API_SECRET{}] is not set",
            exchange_name,
            test_extension(production)
        );
        log::warn!(
            "API SECRET environment variable [{}_API_SECRET{}] is not set",
            exchange_name,
            test_extension(production)
        );
    }

    SecretString::new(secret)
}

/// Get the multicast address of the rbot.
pub fn env_rbot_multicast_addr() -> String {
    let addr = std::env::var("RBOT_MULTICAST_ADDR");
    if addr.is_err() {
        log::info!(
            "RBOT_MULTICAST_ADDR is not set, use default address {}.",
            RBOT_MULTICAST_ADDR
        );
        return RBOT_MULTICAST_ADDR.to_string();
    }

    addr.unwrap()
}

/// Get the multicast port of the rbot.
pub fn env_rbot_multicast_port() -> i64 {
    let port = std::env::var("RBOT_MULTICAST_PORT");
    if port.is_err() {
        log::info!(
            "RBOT_MULTICAST_PORT is not set, use default port {}.",
            DEFAULT_MULTICAST_PORT
        );
        return DEFAULT_MULTICAST_PORT;
    }
    match port.unwrap().parse::<i64>() {
        Ok(port) => port,
        Err(e) => {
            log::warn!("RBOT_MULTICAST_PORT is not a number {}", e);
            DEFAULT_MULTICAST_PORT
        }
    }
}

pub fn is_notebook() -> bool {
    Python::attach(|py| {
        let notebook = PyModule::from_code(
            py,
            c_str!(r#"
import sys

def is_notebook() -> bool:
    if 'google.colab' in sys.modules:
        return True               

    try:
        shell = get_ipython().__class__.__name__
        if shell == "ZMQInteractiveShell":
            return True
        else:
            return False

    except NameError:
        return False            
        "#),
            c_str!("notebook.py"),
            c_str!("notebook"),
        );

        if notebook.is_err() {
            log::debug!("pymodule import error");
            return false;
        }
        let notebook = notebook.unwrap();

        let is_note = notebook.call_method0("is_notebook");
        if is_note.is_err() {
            log::debug!("call python error");
            return false;
        }

        let r = is_note.unwrap().extract::<bool>();
        if r.is_err() {
            log::debug!("result extract error");
            return false;
        }

        log::debug!("all pass result can be trudted.");

        r.unwrap()
    })
}

#[cfg(test)]
mod test_env {
    use arrow::compute::is_not_null;

    use crate::common::init_debug_log;

    use super::is_notebook;

    #[test]
    fn test_is_notebook() {
        pyo3::Python::initialize();
        init_debug_log();

        let note = is_notebook();

        if note {
            log::debug!("NOTEBOOK");
        } else {
            log::debug!("SHELL");
        }
    }
}
