//! JNI bridge into `MainActivity` on Android for MediaStore Downloads export,
//! real `content://` display names & sizes, and phone model detection.
//! Compiles to no-op stubs on desktop targets.

#[cfg(target_os = "android")]
mod imp {
    use std::sync::{Mutex, OnceLock};

    use jni::objects::{GlobalRef, JObject, JString, JValue};
    use jni::{JNIEnv, JavaVM};

    struct Bridge {
        vm: JavaVM,
        activity: GlobalRef,
    }

    static BRIDGE: OnceLock<Mutex<Option<Bridge>>> = OnceLock::new();

    fn slot() -> &'static Mutex<Option<Bridge>> {
        BRIDGE.get_or_init(|| Mutex::new(None))
    }

    /// Called from `MainActivity.onCreate()` right after `super.onCreate()`.
    #[no_mangle]
    pub extern "system" fn Java_com_codedrop_app_MainActivity_nativeInitBridge<'local>(
        env: JNIEnv<'local>,
        activity: JObject<'local>,
    ) {
        if let (Ok(vm), Ok(global)) = (env.get_java_vm(), env.new_global_ref(activity)) {
            if let Ok(mut g) = slot().lock() {
                *g = Some(Bridge { vm, activity: global });
            }
        }
    }

    fn clear_exc(env: &mut JNIEnv<'_>) {
        if env.exception_check().unwrap_or(false) {
            let _ = env.exception_clear();
        }
    }

    fn with_activity<T, F>(f: F) -> Result<T, String>
    where
        F: FnOnce(&mut JNIEnv<'_>, &JObject<'_>) -> Result<T, String>,
    {
        let (vm_ptr, activity) = {
            let g = slot().lock().map_err(|_| "Android bridge lock error".to_string())?;
            let b = g.as_ref().ok_or_else(|| "Android bridge not initialized".to_string())?;
            (b.vm.get_java_vm_pointer(), b.activity.clone())
        };
        let vm = unsafe { JavaVM::from_raw(vm_ptr) }
            .map_err(|e| format!("JavaVM error: {e}"))?;
        let mut env = vm
            .attach_current_thread()
            .map_err(|e| format!("JNI attach error: {e}"))?;
        let res = f(&mut env, activity.as_obj());
        clear_exc(&mut env);
        res
    }

    pub fn get_device_model() -> Option<String> {
        with_activity(|env, activity| {
            let val = env
                .call_method(activity, "getDeviceModel", "()Ljava/lang/String;", &[])
                .map_err(|e| e.to_string())?;
            let obj = val.l().map_err(|e| e.to_string())?;
            if obj.is_null() {
                return Ok(String::new());
            }
            let jstr = JString::from(obj);
            let rust_str: String = env.get_string(&jstr).map_err(|e| e.to_string())?.into();
            Ok(rust_str)
        })
        .ok()
        .filter(|s| !s.trim().is_empty())
    }

    pub fn get_content_display_name(uri: &str) -> Option<String> {
        with_activity(|env, activity| {
            let j_uri = env.new_string(uri).map_err(|e| e.to_string())?;
            let val = env
                .call_method(
                    activity,
                    "getContentDisplayName",
                    "(Ljava/lang/String;)Ljava/lang/String;",
                    &[JValue::Object(&j_uri)],
                )
                .map_err(|e| e.to_string())?;
            let obj = val.l().map_err(|e| e.to_string())?;
            if obj.is_null() {
                return Ok(String::new());
            }
            let jstr = JString::from(obj);
            let rust_str: String = env.get_string(&jstr).map_err(|e| e.to_string())?.into();
            Ok(rust_str)
        })
        .ok()
        .filter(|s| !s.trim().is_empty())
    }

    pub fn get_content_size(uri: &str) -> Option<u64> {
        with_activity(|env, activity| {
            let j_uri = env.new_string(uri).map_err(|e| e.to_string())?;
            let val = env
                .call_method(
                    activity,
                    "getContentSize",
                    "(Ljava/lang/String;)J",
                    &[JValue::Object(&j_uri)],
                )
                .map_err(|e| e.to_string())?;
            let sz = val.j().map_err(|e| e.to_string())?;
            Ok(sz)
        })
        .ok()
        .and_then(|sz| if sz >= 0 { Some(sz as u64) } else { None })
    }

    pub fn export_to_downloads(src_path: &str, rel_path: &str) -> Result<(), String> {
        with_activity(|env, activity| {
            let j_src = env.new_string(src_path).map_err(|e| e.to_string())?;
            let j_rel = env.new_string(rel_path).map_err(|e| e.to_string())?;
            let val = env
                .call_method(
                    activity,
                    "exportToDownloads",
                    "(Ljava/lang/String;Ljava/lang/String;)Ljava/lang/String;",
                    &[JValue::Object(&j_src), JValue::Object(&j_rel)],
                )
                .map_err(|e| e.to_string())?;
            let obj = val.l().map_err(|e| e.to_string())?;
            if obj.is_null() {
                return Ok(());
            }
            let jstr = JString::from(obj);
            let err: String = env.get_string(&jstr).map_err(|e| e.to_string())?.into();
            if err.is_empty() {
                Ok(())
            } else {
                Err(err)
            }
        })
    }

    pub fn take_pending_shared_uris() -> Vec<String> {
        with_activity(|env, activity| {
            let val = env
                .call_method(
                    activity,
                    "takePendingSharedUris",
                    "()[Ljava/lang/String;",
                    &[],
                )
                .map_err(|e| e.to_string())?;
            let obj = val.l().map_err(|e| e.to_string())?;
            if obj.is_null() {
                return Ok(Vec::new());
            }
            let arr = jni::objects::JObjectArray::from(obj);
            let len = env.get_array_length(&arr).map_err(|e| e.to_string())?;
            let mut out = Vec::with_capacity(len.max(0) as usize);
            for i in 0..len {
                if let Ok(elem) = env.get_object_array_element(&arr, i) {
                    if !elem.is_null() {
                        let jstr = JString::from(elem);
                        if let Ok(s) = env.get_string(&jstr) {
                            let rs: String = s.into();
                            if !rs.is_empty() {
                                out.push(rs);
                            }
                        };
                    }
                }
            }
            Ok(out)
        })
        .unwrap_or_default()
    }

    pub fn take_pending_shared_text() -> Option<String> {
        with_activity(|env, activity| {
            let val = env
                .call_method(
                    activity,
                    "takePendingSharedText",
                    "()Ljava/lang/String;",
                    &[],
                )
                .map_err(|e| e.to_string())?;
            let obj = val.l().map_err(|e| e.to_string())?;
            if obj.is_null() {
                return Ok(String::new());
            }
            let jstr = JString::from(obj);
            let rs: String = env.get_string(&jstr).map_err(|e| e.to_string())?.into();
            Ok(rs)
        })
        .ok()
        .filter(|s| !s.is_empty())
    }
}

#[cfg(not(target_os = "android"))]
#[allow(dead_code)]
mod imp {
    pub fn get_device_model() -> Option<String> {
        None
    }

    pub fn get_content_display_name(_uri: &str) -> Option<String> {
        None
    }

    pub fn get_content_size(_uri: &str) -> Option<u64> {
        None
    }

    pub fn export_to_downloads(_src_path: &str, _rel_path: &str) -> Result<(), String> {
        Ok(())
    }

    pub fn take_pending_shared_uris() -> Vec<String> {
        Vec::new()
    }

    pub fn take_pending_shared_text() -> Option<String> {
        None
    }
}

#[allow(unused_imports)]
pub use imp::{
    export_to_downloads, get_content_display_name, get_content_size, get_device_model,
    take_pending_shared_text, take_pending_shared_uris,
};
