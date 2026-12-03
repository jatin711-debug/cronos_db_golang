use libc::size_t;
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering};
use std::hash::Hasher;
use rayon::prelude::*;
use twox_hash::XxHash64;

// Wrapper for raw pointer to make it Sync/Send for Rayon
#[repr(transparent)]
#[derive(Clone, Copy)]
struct SyncPtr(*const u8);
unsafe impl Sync for SyncPtr {}
unsafe impl Send for SyncPtr {}

pub struct BloomFilter {
    bits: Vec<AtomicU64>,
    size_bits: u64,
    num_hashes: u64,
    num_items: AtomicU64,
}

impl BloomFilter {
    fn try_new(expected_items: u64, fpr: f64) -> Option<Self> {
        if expected_items == 0 || !fpr.is_finite() || fpr <= 0.0 || fpr >= 1.0 {
            return None;
        }
        let ln2 = 0.69314718056_f64;
        let bits_per_item = ((-1.0 * fpr.ln() / (ln2 * ln2)).ceil() as u64).max(1);
        let num_hashes = ((bits_per_item as f64 * ln2).ceil() as u64).max(1);

        // Ensure size is a positive multiple of 64 for atomic access without overflow.
        let raw_bits = expected_items.checked_mul(bits_per_item)?;
        let size_bits = raw_bits.checked_add(63)? / 64 * 64;
        if size_bits == 0 {
            return None;
        }

        let num_u64 = usize::try_from(size_bits / 64).ok()?;
        let mut bits = Vec::new();
        bits.try_reserve_exact(num_u64).ok()?;
        for _ in 0..num_u64 {
            bits.push(AtomicU64::new(0));
        }

        Some(BloomFilter {
            bits,
            size_bits,
            num_hashes,
            num_items: AtomicU64::new(0),
        })
    }

    // Double hashing: h1 + i*h2
    #[inline]
    fn get_hash_values(key: &[u8]) -> (u64, u64) {
        let mut hasher1 = XxHash64::with_seed(0);
        hasher1.write(key);
        let h1 = hasher1.finish();

        let mut hasher2 = XxHash64::with_seed(14695981039346656037); // FNV offset basis as random seed
        hasher2.write(key);
        let h2 = hasher2.finish();
        
        (h1, h2)
    }

    fn add(&self, key: &[u8]) {
        let (h1, h2) = Self::get_hash_values(key);
        
        let mut added = false;
        
        for i in 0..self.num_hashes {
            let idx = (h1.wrapping_add(i.wrapping_mul(h2))) % self.size_bits;
            let word_idx = (idx / 64) as usize;
            let bit_mask = 1u64 << (idx % 64);
            
            // Lock-free set
            let atom = &self.bits[word_idx];
            // Relaxed ordering might be okay for bloom filters, but using Relaxed/Release consistency
            // Standard idiom is ORing. 
            // We use fetch_or which is atomic.
            let prev = atom.fetch_or(bit_mask, Ordering::Relaxed);
            
            if (prev & bit_mask) == 0 {
                added = true;
            }
        }
        
        if added {
            self.num_items.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn contains(&self, key: &[u8]) -> bool {
        let (h1, h2) = Self::get_hash_values(key);
        
        for i in 0..self.num_hashes {
            let idx = (h1.wrapping_add(i.wrapping_mul(h2))) % self.size_bits;
            let word_idx = (idx / 64) as usize;
            let bit_mask = 1u64 << (idx % 64);
            
            if self.bits[word_idx].load(Ordering::Relaxed) & bit_mask == 0 {
                return false;
            }
        }
        true
    }
}

// FFI Interface

#[inline]
unsafe fn key_slice<'a>(key_ptr: *const u8, key_len: size_t) -> &'a [u8] {
    if key_len == 0 || key_ptr.is_null() {
        &[]
    } else {
        slice::from_raw_parts(key_ptr, key_len)
    }
}

#[no_mangle]
pub extern "C" fn bloom_new(expected_items: u64, fpr: f64) -> *mut BloomFilter {
    match BloomFilter::try_new(expected_items, fpr) {
        Some(bf) => Box::into_raw(Box::new(bf)),
        None => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub unsafe extern "C" fn bloom_free(ptr: *mut BloomFilter) {
    if !ptr.is_null() {
        drop(Box::from_raw(ptr));
    }
}

#[no_mangle]
pub unsafe extern "C" fn bloom_add(ptr: *mut BloomFilter, key_ptr: *const u8, key_len: size_t) {
    if ptr.is_null() {
        return;
    }
    let bf = &*ptr;
    let key = key_slice(key_ptr, key_len);
    bf.add(key);
}

#[no_mangle]
pub unsafe extern "C" fn bloom_check(ptr: *mut BloomFilter, key_ptr: *const u8, key_len: size_t) -> bool {
    if ptr.is_null() {
        return false;
    }
    let bf = &*ptr;
    let key = key_slice(key_ptr, key_len);
    bf.contains(key)
}

#[no_mangle]
pub unsafe extern "C" fn bloom_count(ptr: *mut BloomFilter) -> u64 {
    if ptr.is_null() {
        return 0;
    }
    let bf = &*ptr;
    bf.num_items.load(Ordering::Relaxed)
}

#[no_mangle]
pub unsafe extern "C" fn bloom_memory_usage(ptr: *mut BloomFilter) -> u64 {
    if ptr.is_null() {
        return 0;
    }
    let bf = &*ptr;
    // Vec size * 8 bytes per u64
    (bf.bits.len() as u64) * 8
}

#[no_mangle]
pub unsafe extern "C" fn bloom_reset(ptr: *mut BloomFilter) {
    if ptr.is_null() {
        return;
    }
    let bf = &*ptr;
    for atom in bf.bits.iter() {
        atom.store(0, Ordering::Relaxed);
    }
    bf.num_items.store(0, Ordering::Relaxed);
}

// Batch check implementation - Parallelized with Rayon
#[no_mangle]
pub unsafe extern "C" fn bloom_check_batch(
    ptr: *mut BloomFilter,
    keys_array: *const *const u8,
    keys_lens: *const size_t,
    num_keys: size_t,
    results_out: *mut bool,
) {
    if ptr.is_null() || num_keys == 0 || keys_array.is_null() || keys_lens.is_null() || results_out.is_null() {
        return;
    }
    let bf = &*ptr;

    // If batch size is small, serial is faster. If large, use parallel.
    if num_keys < 100 {
        let safe_keys = slice::from_raw_parts(keys_array as *const SyncPtr, num_keys);
        let lens = slice::from_raw_parts(keys_lens, num_keys);
        let results = slice::from_raw_parts_mut(results_out, num_keys);

        for i in 0..num_keys {
            let key = key_slice(safe_keys[i].0, lens[i]);
            results[i] = bf.contains(key);
        }
    } else {
        // Parallel: re-create slices inside the branch to ensure proper lifetime
        // Use zip to pair results with keys and lens without capturing enumerate's index
        let safe_keys = slice::from_raw_parts(keys_array as *const SyncPtr, num_keys);
        let lens = slice::from_raw_parts(keys_lens, num_keys);
        let results = slice::from_raw_parts_mut(results_out, num_keys);

        results.par_iter_mut().zip(safe_keys.par_iter()).zip(lens.par_iter()).for_each(|((res, key_ptr), &len)| {
            let key = key_slice(key_ptr.0, len);
            *res = bf.contains(key);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ffi_rejects_invalid_params() {
        assert!(bloom_new(0, 0.01).is_null());
        assert!(bloom_new(100, 0.0).is_null());
        assert!(bloom_new(100, 1.0).is_null());
        assert!(bloom_new(100, -0.5).is_null());
        assert!(bloom_new(100, f64::NAN).is_null());
    }

    #[test]
    fn ffi_handles_null_and_empty_keys() {
        unsafe {
            // Null filter handle must be a safe no-op.
            bloom_add(std::ptr::null_mut(), std::ptr::null(), 0);
            assert!(!bloom_check(std::ptr::null_mut(), std::ptr::null(), 0));
            assert_eq!(bloom_count(std::ptr::null_mut()), 0);
            assert_eq!(bloom_memory_usage(std::ptr::null_mut()), 0);
            bloom_reset(std::ptr::null_mut());
            bloom_check_batch(std::ptr::null_mut(), std::ptr::null(), std::ptr::null(), 0, std::ptr::null_mut());

            // Empty key with null pointer must not trigger UB.
            let ptr = bloom_new(1024, 0.01);
            assert!(!ptr.is_null());
            assert!(!bloom_check(ptr, std::ptr::null(), 0));
            bloom_add(ptr, std::ptr::null(), 0);
            assert!(bloom_check(ptr, std::ptr::null(), 0));
            bloom_free(ptr);
        }
    }
}
