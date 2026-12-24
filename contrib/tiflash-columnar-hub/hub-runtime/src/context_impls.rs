// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::{
    engine_store_helper::{get_engine_store_server_helper, EngineStoreServerHelperExt},
    interfaces_ffi::{RawCppPtr, RawVoidPtr},
};

impl RawCppPtr {
    pub fn into_raw(mut self) -> RawVoidPtr {
        let ptr = self.ptr;
        self.ptr = std::ptr::null_mut();
        ptr
    }

    pub fn is_null(&self) -> bool {
        self.ptr.is_null()
    }
}

unsafe impl Send for RawCppPtr {}

impl Drop for RawCppPtr {
    fn drop(&mut self) {
        if !self.is_null() {
            let helper = get_engine_store_server_helper();
            helper.gc_raw_cpp_ptr(self.ptr, self.type_);
            self.ptr = std::ptr::null_mut();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    };

    use super::*;
    use crate::{
        engine_store_helper::init_engine_store_server_helper,
        interfaces_ffi::{
            BaseBuffView, CppStrWithView, EngineStoreServerHelper, HttpRequestRes,
            HttpRequestStatus, RawCppPtrType,
        },
    };

    static GC_COUNT: AtomicUsize = AtomicUsize::new(0);
    static TEST_LOCK: Mutex<()> = Mutex::new(());

    unsafe extern "C" fn mock_gc_raw_cpp_ptr(ptr: RawVoidPtr, _type: RawCppPtrType) {
        if !ptr.is_null() {
            GC_COUNT.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn install_mock_helper() {
        let helper = Box::leak(Box::new(unsafe {
            std::mem::zeroed::<EngineStoreServerHelper>()
        }));
        helper.fn_gc_raw_cpp_ptr = Some(mock_gc_raw_cpp_ptr);
        init_engine_store_server_helper(helper as *const EngineStoreServerHelper as *const u8);
        GC_COUNT.store(0, Ordering::SeqCst);
    }

    fn dummy_cpp_ptr(value: &mut u8) -> RawCppPtr {
        RawCppPtr {
            ptr: value as *mut u8 as RawVoidPtr,
            type_: 1,
        }
    }

    #[test]
    fn drop_releases_owned_cpp_ptr() {
        let _guard = TEST_LOCK.lock().unwrap();
        install_mock_helper();

        let mut value = 1u8;
        {
            let _owned = dummy_cpp_ptr(&mut value);
        }
        assert_eq!(GC_COUNT.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn into_raw_transfers_ownership_without_gc() {
        let _guard = TEST_LOCK.lock().unwrap();
        install_mock_helper();

        let mut value = 1u8;
        let raw = dummy_cpp_ptr(&mut value).into_raw();
        assert!(!raw.is_null());
        assert_eq!(GC_COUNT.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn dropping_http_request_res_releases_both_cpp_strings() {
        let _guard = TEST_LOCK.lock().unwrap();
        install_mock_helper();

        let mut api_name = 1u8;
        let mut body = 2u8;
        {
            let _res = HttpRequestRes {
                status: HttpRequestStatus::Ok,
                api_name: CppStrWithView {
                    inner: dummy_cpp_ptr(&mut api_name),
                    view: BaseBuffView {
                        data: &api_name as *const u8 as *const _,
                        len: 1,
                    },
                },
                res: CppStrWithView {
                    inner: dummy_cpp_ptr(&mut body),
                    view: BaseBuffView {
                        data: &body as *const u8 as *const _,
                        len: 1,
                    },
                },
            };
        }
        assert_eq!(GC_COUNT.load(Ordering::SeqCst), 2);
    }
}
