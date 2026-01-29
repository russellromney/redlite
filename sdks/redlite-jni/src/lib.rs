//! JNI bindings for Redlite embedded database.
//!
//! This crate provides JNI bindings for use by both Kotlin and Java SDKs.

use jni::objects::{JByteArray, JClass, JObject, JObjectArray, JString, JValue};
use jni::sys::{jboolean, jdouble, jint, jlong, JNI_TRUE, JNI_FALSE};
use jni::JNIEnv;
use redlite::Db as RedliteDb;
use std::time::Duration;

// Helper to convert Rust errors to JNI exceptions
fn throw_exception(env: &mut JNIEnv, message: &str) {
    let _ = env.throw_new("com/redlite/RedliteException", message);
}

// Helper to get string from JString
fn get_string(env: &mut JNIEnv, s: &JString) -> Result<String, String> {
    env.get_string(s)
        .map(|s| s.into())
        .map_err(|e| e.to_string())
}

// Helper to convert byte array to Vec<u8>
fn get_bytes(env: &mut JNIEnv, arr: &JByteArray) -> Result<Vec<u8>, String> {
    let len = env.get_array_length(arr).map_err(|e| e.to_string())? as usize;
    let mut buf = vec![0i8; len];
    env.get_byte_array_region(arr, 0, &mut buf).map_err(|e| e.to_string())?;
    Ok(buf.into_iter().map(|b| b as u8).collect())
}

// Helper to create byte array from Vec<u8>
fn create_byte_array<'a>(env: &mut JNIEnv<'a>, data: &[u8]) -> Result<JByteArray<'a>, String> {
    let arr = env.new_byte_array(data.len() as i32).map_err(|e| e.to_string())?;
    let signed: Vec<i8> = data.iter().map(|&b| b as i8).collect();
    env.set_byte_array_region(&arr, 0, &signed).map_err(|e| e.to_string())?;
    Ok(arr)
}

// ============================================================================
// Database Lifecycle
// ============================================================================

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeOpenMemory(
    _env: JNIEnv,
    _class: JClass,
) -> jlong {
    match RedliteDb::open_memory() {
        Ok(db) => Box::into_raw(Box::new(db)) as jlong,
        Err(_) => 0,
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeOpenWithCache(
    mut env: JNIEnv,
    _class: JClass,
    path: JString,
    cache_mb: jint,
) -> jlong {
    let path_str = match get_string(&mut env, &path) {
        Ok(s) => s,
        Err(_) => return 0,
    };

    match RedliteDb::open_with_cache(&path_str, cache_mb as i64) {
        Ok(db) => Box::into_raw(Box::new(db)) as jlong,
        Err(_) => 0,
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeClose(
    _env: JNIEnv,
    _class: JClass,
    ptr: jlong,
) {
    if ptr != 0 {
        unsafe {
            let _ = Box::from_raw(ptr as *mut RedliteDb);
        }
    }
}

// ============================================================================
// String Commands
// ============================================================================

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeGet<'a>(
    mut env: JNIEnv<'a>,
    _class: JClass,
    ptr: jlong,
    key: JString,
) -> JByteArray<'a> {
    let db = unsafe { &*(ptr as *const RedliteDb) };
    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JByteArray::default();
        }
    };

    match db.get(&key_str) {
        Ok(Some(value)) => {
            match create_byte_array(&mut env, &value) {
                Ok(arr) => arr,
                Err(e) => {
                    throw_exception(&mut env, &e);
                    JByteArray::default()
                }
            }
        }
        Ok(None) => JByteArray::default(),
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            JByteArray::default()
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeSet(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    key: JString,
    value: JByteArray,
    ttl_seconds: jlong,
) -> jboolean {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JNI_FALSE;
        }
    };

    let value_bytes = match get_bytes(&mut env, &value) {
        Ok(b) => b,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JNI_FALSE;
        }
    };

    let ttl = if ttl_seconds > 0 {
        Some(Duration::from_secs(ttl_seconds as u64))
    } else {
        None
    };

    match db.set(&key_str, &value_bytes, ttl) {
        Ok(_) => JNI_TRUE,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            JNI_FALSE
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeSetOpts(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    key: JString,
    value: JByteArray,
    ex: jlong,
    px: jlong,
    nx: jboolean,
    xx: jboolean,
) -> jboolean {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JNI_FALSE;
        }
    };

    let value_bytes = match get_bytes(&mut env, &value) {
        Ok(b) => b,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JNI_FALSE;
        }
    };

    let ttl = if ex > 0 {
        Some(Duration::from_secs(ex as u64))
    } else if px > 0 {
        Some(Duration::from_millis(px as u64))
    } else {
        None
    };

    let opts = redlite::SetOptions {
        ttl,
        nx: nx == JNI_TRUE,
        xx: xx == JNI_TRUE,
    };

    match db.set_opts(&key_str, &value_bytes, opts) {
        Ok(true) => JNI_TRUE,
        Ok(false) => JNI_FALSE,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            JNI_FALSE
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeSetex(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    key: JString,
    seconds: jlong,
    value: JByteArray,
) -> jboolean {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JNI_FALSE;
        }
    };

    let value_bytes = match get_bytes(&mut env, &value) {
        Ok(b) => b,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JNI_FALSE;
        }
    };

    match db.setex(&key_str, seconds, &value_bytes) {
        Ok(_) => JNI_TRUE,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            JNI_FALSE
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeIncr(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    key: JString,
) -> jlong {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return 0;
        }
    };

    match db.incr(&key_str) {
        Ok(v) => v,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            0
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeDecr(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    key: JString,
) -> jlong {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return 0;
        }
    };

    match db.decr(&key_str) {
        Ok(v) => v,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            0
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeIncrby(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    key: JString,
    amount: jlong,
) -> jlong {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return 0;
        }
    };

    match db.incrby(&key_str, amount) {
        Ok(v) => v,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            0
        }
    }
}

// ============================================================================
// Key Commands
// ============================================================================

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeDelete(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    keys: JObjectArray,
) -> jlong {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let len = match env.get_array_length(&keys) {
        Ok(l) => l as usize,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return 0;
        }
    };

    let mut key_strings = Vec::with_capacity(len);
    for i in 0..len {
        let obj = match env.get_object_array_element(&keys, i as i32) {
            Ok(o) => o,
            Err(e) => {
                throw_exception(&mut env, &e.to_string());
                return 0;
            }
        };
        let jstr: JString = obj.into();
        match get_string(&mut env, &jstr) {
            Ok(s) => key_strings.push(s),
            Err(e) => {
                throw_exception(&mut env, &e);
                return 0;
            }
        }
    }

    let key_refs: Vec<&str> = key_strings.iter().map(|s| s.as_str()).collect();
    match db.del(&key_refs) {
        Ok(n) => n as jlong,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            0
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeExists(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    keys: JObjectArray,
) -> jlong {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let len = match env.get_array_length(&keys) {
        Ok(l) => l as usize,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return 0;
        }
    };

    let mut key_strings = Vec::with_capacity(len);
    for i in 0..len {
        let obj = match env.get_object_array_element(&keys, i as i32) {
            Ok(o) => o,
            Err(e) => {
                throw_exception(&mut env, &e.to_string());
                return 0;
            }
        };
        let jstr: JString = obj.into();
        match get_string(&mut env, &jstr) {
            Ok(s) => key_strings.push(s),
            Err(e) => {
                throw_exception(&mut env, &e);
                return 0;
            }
        }
    }

    let key_refs: Vec<&str> = key_strings.iter().map(|s| s.as_str()).collect();
    match db.exists(&key_refs) {
        Ok(n) => n as jlong,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            0
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeTtl(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    key: JString,
) -> jlong {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return -2;
        }
    };

    match db.ttl(&key_str) {
        Ok(v) => v,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            -2
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeExpire(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    key: JString,
    seconds: jlong,
) -> jboolean {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JNI_FALSE;
        }
    };

    match db.expire(&key_str, seconds) {
        Ok(true) => JNI_TRUE,
        Ok(false) => JNI_FALSE,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            JNI_FALSE
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeFlushdb(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
) -> jboolean {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    match db.flushdb() {
        Ok(_) => JNI_TRUE,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            JNI_FALSE
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeDbsize(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
) -> jlong {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    match db.dbsize() {
        Ok(n) => n as jlong,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            0
        }
    }
}

// ============================================================================
// Server Commands
// ============================================================================

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeVacuum(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
) -> jlong {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    match db.vacuum() {
        Ok(n) => n as jlong,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            0
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativePing<'a>(
    mut env: JNIEnv<'a>,
    _class: JClass,
    _ptr: jlong,
) -> JString<'a> {
    match env.new_string("PONG") {
        Ok(s) => s,
        Err(_) => JString::default(),
    }
}

// ============================================================================
// HyperLogLog Commands
// ============================================================================

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativePfadd<'a>(
    mut env: JNIEnv<'a>,
    _class: JClass,
    ptr: jlong,
    key: JString,
    elements: JObjectArray,
) -> jboolean {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JNI_FALSE;
        }
    };

    let len = match env.get_array_length(&elements) {
        Ok(l) => l as usize,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return JNI_FALSE;
        }
    };

    let mut values = Vec::with_capacity(len);
    for i in 0..len {
        let elem = match env.get_object_array_element(&elements, i as i32) {
            Ok(obj) => obj,
            Err(e) => {
                throw_exception(&mut env, &e.to_string());
                return JNI_FALSE;
            }
        };
        let bytes_arr = JByteArray::from(elem);
        match get_bytes(&mut env, &bytes_arr) {
            Ok(b) => values.push(b),
            Err(e) => {
                throw_exception(&mut env, &e);
                return JNI_FALSE;
            }
        }
    }

    match db.pfadd(&key_str, &values) {
        Ok(modified) => if modified { JNI_TRUE } else { JNI_FALSE },
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            JNI_FALSE
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativePfcount(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    keys: JObjectArray,
) -> jlong {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let len = match env.get_array_length(&keys) {
        Ok(l) => l as usize,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return 0;
        }
    };

    let mut key_strs = Vec::with_capacity(len);
    for i in 0..len {
        let key_obj = match env.get_object_array_element(&keys, i as i32) {
            Ok(obj) => obj,
            Err(e) => {
                throw_exception(&mut env, &e.to_string());
                return 0;
            }
        };
        let key_str = JString::from(key_obj);
        match get_string(&mut env, &key_str) {
            Ok(s) => key_strs.push(s),
            Err(e) => {
                throw_exception(&mut env, &e);
                return 0;
            }
        }
    }

    let key_refs: Vec<&str> = key_strs.iter().map(|s| s.as_str()).collect();
    match db.pfcount(&key_refs) {
        Ok(count) => count as jlong,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            0
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativePfmerge(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    destination: JString,
    sources: JObjectArray,
) {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let dest_str = match get_string(&mut env, &destination) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return;
        }
    };

    let len = match env.get_array_length(&sources) {
        Ok(l) => l as usize,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return;
        }
    };

    let mut source_strs = Vec::with_capacity(len);
    for i in 0..len {
        let src_obj = match env.get_object_array_element(&sources, i as i32) {
            Ok(obj) => obj,
            Err(e) => {
                throw_exception(&mut env, &e.to_string());
                return;
            }
        };
        let src_str = JString::from(src_obj);
        match get_string(&mut env, &src_str) {
            Ok(s) => source_strs.push(s),
            Err(e) => {
                throw_exception(&mut env, &e);
                return;
            }
        }
    }

    let source_refs: Vec<&str> = source_strs.iter().map(|s| s.as_str()).collect();
    if let Err(e) = db.pfmerge(&dest_str, &source_refs) {
        throw_exception(&mut env, &e.to_string());
    }
}

// ============================================================================
// Bloom Filter Commands
// ============================================================================

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeBfReserve(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    key: JString,
    error_rate: jdouble,
    capacity: jlong,
) {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return;
        }
    };

    if let Err(e) = db.bf_reserve(&key_str, error_rate, capacity, None, false) {
        throw_exception(&mut env, &e.to_string());
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeBfAdd<'a>(
    mut env: JNIEnv<'a>,
    _class: JClass,
    ptr: jlong,
    key: JString,
    item: JByteArray,
) -> jboolean {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JNI_FALSE;
        }
    };

    let item_bytes = match get_bytes(&mut env, &item) {
        Ok(b) => b,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JNI_FALSE;
        }
    };

    match db.bf_add(&key_str, &item_bytes) {
        Ok(added) => if added { JNI_TRUE } else { JNI_FALSE },
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            JNI_FALSE
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeBfExists<'a>(
    mut env: JNIEnv<'a>,
    _class: JClass,
    ptr: jlong,
    key: JString,
    item: JByteArray,
) -> jboolean {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JNI_FALSE;
        }
    };

    let item_bytes = match get_bytes(&mut env, &item) {
        Ok(b) => b,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JNI_FALSE;
        }
    };

    match db.bf_exists(&key_str, &item_bytes) {
        Ok(exists) => if exists { JNI_TRUE } else { JNI_FALSE },
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            JNI_FALSE
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeBfMadd<'a>(
    mut env: JNIEnv<'a>,
    _class: JClass,
    ptr: jlong,
    key: JString,
    items: JObjectArray,
) -> jni::objects::JBooleanArray<'a> {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return jni::objects::JBooleanArray::default();
        }
    };

    let len = match env.get_array_length(&items) {
        Ok(l) => l as usize,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return jni::objects::JBooleanArray::default();
        }
    };

    let mut item_vecs = Vec::with_capacity(len);
    for i in 0..len {
        let item_obj = match env.get_object_array_element(&items, i as i32) {
            Ok(obj) => obj,
            Err(e) => {
                throw_exception(&mut env, &e.to_string());
                return jni::objects::JBooleanArray::default();
            }
        };
        let item_arr = JByteArray::from(item_obj);
        match get_bytes(&mut env, &item_arr) {
            Ok(b) => item_vecs.push(b),
            Err(e) => {
                throw_exception(&mut env, &e);
                return jni::objects::JBooleanArray::default();
            }
        }
    }

    let item_refs: Vec<&[u8]> = item_vecs.iter().map(|v| v.as_slice()).collect();
    let results = match db.bf_madd(&key_str, &item_refs) {
        Ok(r) => r,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return jni::objects::JBooleanArray::default();
        }
    };

    let bool_array = match env.new_boolean_array(results.len() as i32) {
        Ok(arr) => arr,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return jni::objects::JBooleanArray::default();
        }
    };

    let jni_bools: Vec<jboolean> = results.iter().map(|&b| if b { JNI_TRUE } else { JNI_FALSE }).collect();
    if let Err(e) = env.set_boolean_array_region(&bool_array, 0, &jni_bools) {
        throw_exception(&mut env, &e.to_string());
        return jni::objects::JBooleanArray::default();
    }

    bool_array
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeBfMexists<'a>(
    mut env: JNIEnv<'a>,
    _class: JClass,
    ptr: jlong,
    key: JString,
    items: JObjectArray,
) -> jni::objects::JBooleanArray<'a> {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return jni::objects::JBooleanArray::default();
        }
    };

    let len = match env.get_array_length(&items) {
        Ok(l) => l as usize,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return jni::objects::JBooleanArray::default();
        }
    };

    let mut item_vecs = Vec::with_capacity(len);
    for i in 0..len {
        let item_obj = match env.get_object_array_element(&items, i as i32) {
            Ok(obj) => obj,
            Err(e) => {
                throw_exception(&mut env, &e.to_string());
                return jni::objects::JBooleanArray::default();
            }
        };
        let item_arr = JByteArray::from(item_obj);
        match get_bytes(&mut env, &item_arr) {
            Ok(b) => item_vecs.push(b),
            Err(e) => {
                throw_exception(&mut env, &e);
                return jni::objects::JBooleanArray::default();
            }
        }
    }

    let item_refs: Vec<&[u8]> = item_vecs.iter().map(|v| v.as_slice()).collect();
    let results = match db.bf_mexists(&key_str, &item_refs) {
        Ok(r) => r,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return jni::objects::JBooleanArray::default();
        }
    };

    let bool_array = match env.new_boolean_array(results.len() as i32) {
        Ok(arr) => arr,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return jni::objects::JBooleanArray::default();
        }
    };

    let jni_bools: Vec<jboolean> = results.iter().map(|&b| if b { JNI_TRUE } else { JNI_FALSE }).collect();
    if let Err(e) = env.set_boolean_array_region(&bool_array, 0, &jni_bools) {
        throw_exception(&mut env, &e.to_string());
        return jni::objects::JBooleanArray::default();
    }

    bool_array
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeBfCard(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    key: JString,
) -> jlong {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return 0;
        }
    };

    match db.bf_card(&key_str) {
        Ok(card) => card as jlong,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            0
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeBfInfo<'a>(
    mut env: JNIEnv<'a>,
    _class: JClass,
    ptr: jlong,
    key: JString,
) -> jni::objects::JLongArray<'a> {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return jni::objects::JLongArray::default();
        }
    };

    let info = match db.bf_info(&key_str) {
        Ok(i) => i,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return jni::objects::JLongArray::default();
        }
    };

    let long_array = match env.new_long_array(6) {
        Ok(arr) => arr,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return jni::objects::JLongArray::default();
        }
    };

    let values = vec![
        info.capacity as jlong,
        info.size as jlong,
        info.num_hashes as jlong,
        info.num_bits as jlong,
        (info.error_rate * 1000000.0) as jlong,
        info.cardinality as jlong,
    ];

    if let Err(e) = env.set_long_array_region(&long_array, 0, &values) {
        throw_exception(&mut env, &e.to_string());
        return jni::objects::JLongArray::default();
    }

    long_array
}

// ============================================================================
// Time Series Commands
// ============================================================================

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeTsAdd(
    mut env: JNIEnv,
    _class: JClass,
    ptr: jlong,
    key: JString,
    timestamp: jlong,
    value: jdouble,
) -> jlong {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return -1;
        }
    };

    match db.ts_add(&key_str, timestamp, value) {
        Ok(ts) => ts as jlong,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            -1
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeTsGet<'a>(
    mut env: JNIEnv<'a>,
    _class: JClass,
    ptr: jlong,
    key: JString,
) -> jni::objects::JLongArray<'a> {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return jni::objects::JLongArray::default();
        }
    };

    let point = match db.ts_get(&key_str) {
        Ok(Some(p)) => p,
        Ok(None) => return jni::objects::JLongArray::default(),
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return jni::objects::JLongArray::default();
        }
    };

    let long_array = match env.new_long_array(2) {
        Ok(arr) => arr,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return jni::objects::JLongArray::default();
        }
    };

    let values = vec![point.timestamp as jlong, point.value.to_bits() as jlong];
    if let Err(e) = env.set_long_array_region(&long_array, 0, &values) {
        throw_exception(&mut env, &e.to_string());
        return jni::objects::JLongArray::default();
    }

    long_array
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeTsRange<'a>(
    mut env: JNIEnv<'a>,
    _class: JClass,
    ptr: jlong,
    key: JString,
    from_timestamp: jlong,
    to_timestamp: jlong,
) -> JObjectArray<'a> {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JObjectArray::default();
        }
    };

    let points = match db.ts_range(&key_str, from_timestamp, to_timestamp) {
        Ok(p) => p,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return JObjectArray::default();
        }
    };

    let long_array_class = match env.find_class("[J") {
        Ok(cls) => cls,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return JObjectArray::default();
        }
    };

    let result_array = match env.new_object_array(points.len() as i32, &long_array_class, JObject::null()) {
        Ok(arr) => arr,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return JObjectArray::default();
        }
    };

    for (i, point) in points.iter().enumerate() {
        let point_array = match env.new_long_array(2) {
            Ok(arr) => arr,
            Err(e) => {
                throw_exception(&mut env, &e.to_string());
                return JObjectArray::default();
            }
        };

        let values = vec![point.timestamp as jlong, point.value.to_bits() as jlong];
        if let Err(e) = env.set_long_array_region(&point_array, 0, &values) {
            throw_exception(&mut env, &e.to_string());
            return JObjectArray::default();
        }

        if let Err(e) = env.set_object_array_element(&result_array, i as i32, point_array) {
            throw_exception(&mut env, &e.to_string());
            return JObjectArray::default();
        }
    }

    result_array
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeTsRangeAgg<'a>(
    mut env: JNIEnv<'a>,
    _class: JClass,
    ptr: jlong,
    key: JString,
    from_timestamp: jlong,
    to_timestamp: jlong,
    aggregation: JString,
    bucket_duration: jlong,
) -> JObjectArray<'a> {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JObjectArray::default();
        }
    };

    let agg_str = match get_string(&mut env, &aggregation) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return JObjectArray::default();
        }
    };

    let points = match db.ts_range_agg(&key_str, from_timestamp, to_timestamp, &agg_str, bucket_duration) {
        Ok(p) => p,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return JObjectArray::default();
        }
    };

    let long_array_class = match env.find_class("[J") {
        Ok(cls) => cls,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return JObjectArray::default();
        }
    };

    let result_array = match env.new_object_array(points.len() as i32, &long_array_class, JObject::null()) {
        Ok(arr) => arr,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return JObjectArray::default();
        }
    };

    for (i, point) in points.iter().enumerate() {
        let point_array = match env.new_long_array(2) {
            Ok(arr) => arr,
            Err(e) => {
                throw_exception(&mut env, &e.to_string());
                return JObjectArray::default();
            }
        };

        let values = vec![point.timestamp as jlong, point.value.to_bits() as jlong];
        if let Err(e) = env.set_long_array_region(&point_array, 0, &values) {
            throw_exception(&mut env, &e.to_string());
            return JObjectArray::default();
        }

        if let Err(e) = env.set_object_array_element(&result_array, i as i32, point_array) {
            throw_exception(&mut env, &e.to_string());
            return JObjectArray::default();
        }
    }

    result_array
}

#[no_mangle]
pub extern "system" fn Java_com_redlite_EmbeddedDb_nativeTsInfo<'a>(
    mut env: JNIEnv<'a>,
    _class: JClass,
    ptr: jlong,
    key: JString,
) -> jni::objects::JLongArray<'a> {
    let db = unsafe { &*(ptr as *const RedliteDb) };

    let key_str = match get_string(&mut env, &key) {
        Ok(s) => s,
        Err(e) => {
            throw_exception(&mut env, &e);
            return jni::objects::JLongArray::default();
        }
    };

    let info = match db.ts_info(&key_str) {
        Ok(i) => i,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return jni::objects::JLongArray::default();
        }
    };

    let long_array = match env.new_long_array(3) {
        Ok(arr) => arr,
        Err(e) => {
            throw_exception(&mut env, &e.to_string());
            return jni::objects::JLongArray::default();
        }
    };

    let values = vec![
        info.total_samples as jlong,
        info.first_timestamp as jlong,
        info.last_timestamp as jlong,
    ];

    if let Err(e) = env.set_long_array_region(&long_array, 0, &values) {
        throw_exception(&mut env, &e.to_string());
        return jni::objects::JLongArray::default();
    }

    long_array
}

// Note: Additional methods for Hash, List, Set, Sorted Set, etc. would follow
// the same pattern. This is a representative subset demonstrating the JNI
// binding approach.
