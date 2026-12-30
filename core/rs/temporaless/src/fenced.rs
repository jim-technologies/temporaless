//! Qualified single-transaction atomic store and canonical fenced-execution
//! validation for `FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS`.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use prost::{Message, Name};

use crate::storage::{
    ActivityKey, ClaimKey, DueTimer, EventKey, QueryStore, Store, StoreError, TimerKey,
    WorkflowKey, activity_key_from_proto, duration_from_proto, event_key_from_proto,
    normalized_namespace, proto_timestamp, system_time_from_proto, timer_key_from_proto,
    validate_activity_record, validate_claim_record, validate_component,
    validate_event_delivery_record, validate_event_record, validate_latest_pointer_reference,
    validate_timer_record, validate_workflow_record, workflow_key_from_proto,
};
use crate::{reserved_names, v1};

/// Maximum monotonic generation bound declared in `temporaless.proto`.
pub const MAX_EXECUTION_GENERATION: u64 = 9_223_372_036_854_775_807;
/// Default serialized byte ceiling for `ApplyExecutionMutationsRequest`.
pub const DEFAULT_MAX_EXECUTION_BATCH_BYTES: usize = 8 << 20;
const MAX_MUTATIONS_PER_BATCH: usize = 100;

static INCARNATION_COUNTER: AtomicU64 = AtomicU64::new(1);

fn default_incarnation() -> String {
    let seq = INCARNATION_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("inc_{}_{}_{}", std::process::id(), nanos, seq)
}

// ---------------------------------------------------------------------------
// Pure-Rust FIPS 180-4 SHA-256 (zero external crate dependency)
// ---------------------------------------------------------------------------

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

pub(crate) fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn request_digest_bytes(full_name: &str, payload: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(full_name.len() + 1 + payload.len());
    buf.extend_from_slice(full_name.as_bytes());
    buf.push(0);
    buf.extend_from_slice(payload);
    sha256(&buf).to_vec()
}

fn execution_request_sha256<M: Message + Name>(msg: &M) -> Vec<u8> {
    request_digest_bytes(&M::full_name(), &msg.encode_to_vec())
}

/// Deterministic serialization for `ApplyExecutionMutationsRequest` whose nested
/// records contain `HashMap<String, String>` annotations. Sorts map entries so
/// identical requests produce identical digests across calls within an incarnation.
fn apply_mutations_request_sha256(req: &v1::ApplyExecutionMutationsRequest) -> Vec<u8> {
    let mut buf = Vec::new();
    if let Some(ref token) = req.token {
        let tb = token.encode_to_vec();
        buf.extend_from_slice(&(tb.len() as u64).to_be_bytes());
        buf.extend_from_slice(&tb);
    }
    buf.extend_from_slice(&(req.operation_id.len() as u64).to_be_bytes());
    buf.extend_from_slice(req.operation_id.as_bytes());
    buf.extend_from_slice(&(req.mutations.len() as u64).to_be_bytes());
    for mutation in &req.mutations {
        match &mutation.mutation {
            Some(v1::execution_mutation::Mutation::PutWorkflow(wf)) => {
                buf.push(1);
                let mut stripped = wf.clone();
                let sorted: BTreeMap<&String, &String> = wf.annotations.iter().collect();
                stripped.annotations.clear();
                let b = stripped.encode_to_vec();
                buf.extend_from_slice(&(b.len() as u64).to_be_bytes());
                buf.extend_from_slice(&b);
                encode_sorted_map(&mut buf, &sorted);
            }
            Some(v1::execution_mutation::Mutation::PutActivity(act)) => {
                buf.push(2);
                let mut stripped = act.clone();
                let sorted: BTreeMap<&String, &String> = act.annotations.iter().collect();
                stripped.annotations.clear();
                let b = stripped.encode_to_vec();
                buf.extend_from_slice(&(b.len() as u64).to_be_bytes());
                buf.extend_from_slice(&b);
                encode_sorted_map(&mut buf, &sorted);
            }
            other => {
                buf.push(3);
                let m = v1::ExecutionMutation {
                    mutation: other.clone(),
                };
                let b = m.encode_to_vec();
                buf.extend_from_slice(&(b.len() as u64).to_be_bytes());
                buf.extend_from_slice(&b);
            }
        }
    }
    request_digest_bytes(&v1::ApplyExecutionMutationsRequest::full_name(), &buf)
}

fn encode_sorted_map(buf: &mut Vec<u8>, map: &BTreeMap<&String, &String>) {
    buf.extend_from_slice(&(map.len() as u64).to_be_bytes());
    for (k, v) in map {
        buf.extend_from_slice(&(k.len() as u64).to_be_bytes());
        buf.extend_from_slice(k.as_bytes());
        buf.extend_from_slice(&(v.len() as u64).to_be_bytes());
        buf.extend_from_slice(v.as_bytes());
    }
}

// ---------------------------------------------------------------------------
// Capability & Contract Validation
// ---------------------------------------------------------------------------

/// Validate `GetStoreCapabilitiesResponse` fenced execution fields.
/// Unknown capabilities or `ATOMIC_RUN_MUTATIONS` with an empty incarnation
/// fail closed with `StoreError::Unsupported`.
pub fn validate_fenced_execution_capabilities(
    resp: &v1::GetStoreCapabilitiesResponse,
) -> Result<(v1::FencedExecutionCapability, String), StoreError> {
    match v1::FencedExecutionCapability::try_from(resp.fenced_execution_capability) {
        Ok(
            v1::FencedExecutionCapability::Unspecified | v1::FencedExecutionCapability::Unsupported,
        ) => Ok((v1::FencedExecutionCapability::Unsupported, String::new())),
        Ok(v1::FencedExecutionCapability::AtomicRunMutations) => {
            let inc = &resp.fenced_execution_store_incarnation;
            if inc.is_empty() || inc.len() > 256 {
                return Err(StoreError::Unsupported(
                    "store advertised ATOMIC_RUN_MUTATIONS without a valid store incarnation"
                        .into(),
                ));
            }
            Ok((
                v1::FencedExecutionCapability::AtomicRunMutations,
                inc.clone(),
            ))
        }
        Err(_) => Err(StoreError::Unsupported(format!(
            "fenced execution is not implemented: capability {}",
            resp.fenced_execution_capability
        ))),
    }
}

fn validate_bounded_str(field: &str, value: &str) -> Result<(), StoreError> {
    if value.is_empty() || value.len() > 256 {
        return Err(StoreError::InvalidKey(format!(
            "{field} must be 1..=256 bytes"
        )));
    }
    Ok(())
}

pub(crate) fn validate_fenced_options(
    opts: &v1::FencedExecutionOptions,
) -> Result<Duration, StoreError> {
    validate_bounded_str("owner_id", &opts.owner_id)?;
    validate_bounded_str("acquisition_id", &opts.acquisition_id)?;
    let dur_proto = opts
        .lease_duration
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("lease_duration is required".into()))?;
    let dur = duration_from_proto("lease_duration", dur_proto)?;
    if dur.is_zero() {
        return Err(StoreError::InvalidKey(
            "lease_duration must be positive".into(),
        ));
    }
    Ok(dur)
}

pub(crate) fn validate_execution_token(
    token: &v1::ExecutionToken,
) -> Result<WorkflowKey, StoreError> {
    let key_proto = token
        .key
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("token.key is required".into()))?;
    let key = workflow_key_from_proto(key_proto);
    key.validate()?;
    validate_bounded_str("token.store_incarnation", &token.store_incarnation)?;
    validate_bounded_str("token.owner_id", &token.owner_id)?;
    validate_bounded_str("token.acquisition_id", &token.acquisition_id)?;
    if token.generation == 0 || token.generation > MAX_EXECUTION_GENERATION {
        return Err(StoreError::InvalidKey(format!(
            "token.generation must be in 1..={MAX_EXECUTION_GENERATION}"
        )));
    }
    Ok(key)
}

pub(crate) fn validate_acquire_request(
    req: &v1::AcquireExecutionRequest,
) -> Result<(WorkflowKey, Duration), StoreError> {
    let key_proto = req
        .key
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("key is required".into()))?;
    let key = workflow_key_from_proto(key_proto);
    key.validate()?;
    let opts = req
        .options
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("options are required".into()))?;
    let dur = validate_fenced_options(opts)?;
    validate_bounded_str("operation_id", &req.operation_id)?;
    validate_bounded_str("store_incarnation", &req.store_incarnation)?;
    Ok((key, dur))
}

pub(crate) fn validate_renew_request(
    req: &v1::RenewExecutionRequest,
) -> Result<(WorkflowKey, Duration), StoreError> {
    let token = req
        .token
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("token is required".into()))?;
    let key = validate_execution_token(token)?;
    let dur_proto = req
        .lease_duration
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("lease_duration is required".into()))?;
    let dur = duration_from_proto("lease_duration", dur_proto)?;
    if dur.is_zero() {
        return Err(StoreError::InvalidKey(
            "lease_duration must be positive".into(),
        ));
    }
    validate_bounded_str("operation_id", &req.operation_id)?;
    Ok((key, dur))
}

pub(crate) fn validate_release_request(
    req: &v1::ReleaseExecutionRequest,
) -> Result<WorkflowKey, StoreError> {
    let token = req
        .token
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("token is required".into()))?;
    let key = validate_execution_token(token)?;
    validate_bounded_str("operation_id", &req.operation_id)?;
    Ok(key)
}

pub(crate) fn validate_apply_mutations_request(
    req: &v1::ApplyExecutionMutationsRequest,
    max_batch_bytes: usize,
) -> Result<WorkflowKey, StoreError> {
    if req.encoded_len() > max_batch_bytes {
        return Err(StoreError::InvalidKey(format!(
            "apply execution mutations request exceeds {max_batch_bytes} bytes"
        )));
    }
    let token = req
        .token
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("token is required".into()))?;
    let run = validate_execution_token(token)?;
    validate_bounded_str("operation_id", &req.operation_id)?;
    if req.mutations.is_empty() || req.mutations.len() > MAX_MUTATIONS_PER_BATCH {
        return Err(StoreError::InvalidKey(format!(
            "mutations must contain 1..={MAX_MUTATIONS_PER_BATCH} items"
        )));
    }
    for (idx, mutation) in req.mutations.iter().enumerate() {
        validate_mutation_scope(mutation, &run)
            .map_err(|err| StoreError::InvalidKey(format!("mutation[{idx}]: {err}")))?;
    }
    Ok(run)
}

pub(crate) fn validate_get_operation_request(
    req: &v1::GetExecutionOperationRequest,
) -> Result<WorkflowKey, StoreError> {
    let key_proto = req
        .key
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("key is required".into()))?;
    let key = workflow_key_from_proto(key_proto);
    key.validate()?;
    validate_bounded_str("store_incarnation", &req.store_incarnation)?;
    validate_bounded_str("operation_id", &req.operation_id)?;
    Ok(key)
}

fn same_run(run: &WorkflowKey, ns: &str, wf_id: &str, run_id: &str) -> bool {
    normalized_namespace(&run.namespace) == normalized_namespace(ns)
        && run.workflow_id == wf_id
        && run.run_id == run_id
}

fn validate_mutation_scope(
    mutation: &v1::ExecutionMutation,
    run: &WorkflowKey,
) -> Result<(), StoreError> {
    match mutation.mutation.as_ref() {
        Some(v1::execution_mutation::Mutation::PutWorkflow(rec)) => {
            let k = validate_workflow_record(rec, None)?;
            if !same_run(run, &k.namespace, &k.workflow_id, &k.run_id) {
                return Err(StoreError::InvalidKey(
                    "put_workflow crosses execution token run".into(),
                ));
            }
            Ok(())
        }
        Some(v1::execution_mutation::Mutation::PutActivity(rec)) => {
            let k = validate_activity_record(rec, None)?;
            if !same_run(run, &k.namespace, &k.workflow_id, &k.run_id) {
                return Err(StoreError::InvalidKey(
                    "put_activity crosses execution token run".into(),
                ));
            }
            Ok(())
        }
        Some(v1::execution_mutation::Mutation::PutTimer(rec)) => {
            let k = validate_timer_record(rec, None)?;
            if !same_run(run, &k.namespace, &k.workflow_id, &k.run_id) {
                return Err(StoreError::InvalidKey(
                    "put_timer crosses execution token run".into(),
                ));
            }
            Ok(())
        }
        Some(v1::execution_mutation::Mutation::PutEvent(rec)) => {
            let k = validate_event_record(rec, None)?;
            if !same_run(run, &k.namespace, &k.workflow_id, &k.run_id) {
                return Err(StoreError::InvalidKey(
                    "put_event crosses execution token run".into(),
                ));
            }
            Ok(())
        }
        Some(v1::execution_mutation::Mutation::DeleteWorkflow(k)) => {
            let wk = workflow_key_from_proto(k);
            wk.validate()?;
            if !same_run(run, &wk.namespace, &wk.workflow_id, &wk.run_id) {
                return Err(StoreError::InvalidKey(
                    "delete_workflow crosses execution token run".into(),
                ));
            }
            Ok(())
        }
        Some(v1::execution_mutation::Mutation::DeleteActivity(k)) => {
            let ak = activity_key_from_proto(k);
            ak.validate()?;
            if !same_run(run, &ak.namespace, &ak.workflow_id, &ak.run_id) {
                return Err(StoreError::InvalidKey(
                    "delete_activity crosses execution token run".into(),
                ));
            }
            Ok(())
        }
        Some(v1::execution_mutation::Mutation::DeleteTimer(k)) => {
            let tk = timer_key_from_proto(k);
            tk.validate()?;
            if !same_run(run, &tk.namespace, &tk.workflow_id, &tk.run_id) {
                return Err(StoreError::InvalidKey(
                    "delete_timer crosses execution token run".into(),
                ));
            }
            Ok(())
        }
        Some(v1::execution_mutation::Mutation::DeleteEvent(k)) => {
            let ek = event_key_from_proto(k);
            ek.validate()?;
            if !same_run(run, &ek.namespace, &ek.workflow_id, &ek.run_id) {
                return Err(StoreError::InvalidKey(
                    "delete_event crosses execution token run".into(),
                ));
            }
            Ok(())
        }
        None => Err(StoreError::InvalidKey(
            "mutation variant is required".into(),
        )),
    }
}

fn validate_lease(lease: &v1::ExecutionLease) -> Result<(), StoreError> {
    let token = lease
        .token
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("lease.token is required".into()))?;
    validate_execution_token(token).map_err(|e| StoreError::CorruptRecord(e.to_string()))?;
    let obs = lease
        .observed_at
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("lease.observed_at is required".into()))?;
    let exp = lease
        .expires_at
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("lease.expires_at is required".into()))?;
    let obs_t = system_time_from_proto("lease.observed_at", obs)?;
    let exp_t = system_time_from_proto("lease.expires_at", exp)?;
    if exp_t <= obs_t {
        return Err(StoreError::CorruptRecord(
            "execution lease must expire after observed_at".into(),
        ));
    }
    Ok(())
}

fn same_wf_key_proto(a: Option<&v1::WorkflowKey>, b: Option<&v1::WorkflowKey>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => {
            normalized_namespace(&a.namespace) == normalized_namespace(&b.namespace)
                && a.workflow_id == b.workflow_id
                && a.run_id == b.run_id
        }
        _ => false,
    }
}

fn same_token_proto(a: Option<&v1::ExecutionToken>, b: Option<&v1::ExecutionToken>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => {
            same_wf_key_proto(a.key.as_ref(), b.key.as_ref())
                && a.store_incarnation == b.store_incarnation
                && a.owner_id == b.owner_id
                && a.acquisition_id == b.acquisition_id
                && a.generation == b.generation
        }
        _ => false,
    }
}

fn validate_receipt_common(
    receipt: &v1::ExecutionOperationReceipt,
    expected_key: &v1::WorkflowKey,
    expected_op_id: &str,
    expected_incarnation: &str,
) -> Result<(), StoreError> {
    if !same_wf_key_proto(receipt.key.as_ref(), Some(expected_key)) {
        return Err(StoreError::CorruptRecord(
            "receipt key does not match request".into(),
        ));
    }
    if receipt.operation_id != expected_op_id {
        return Err(StoreError::CorruptRecord(
            "receipt operation_id does not match request".into(),
        ));
    }
    if receipt.store_incarnation != expected_incarnation {
        return Err(StoreError::CorruptRecord(
            "receipt store_incarnation does not match request".into(),
        ));
    }
    if receipt.request_sha256.len() != 32 {
        return Err(StoreError::CorruptRecord(
            "receipt request_sha256 must be 32 bytes".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_acquire_response(
    req: &v1::AcquireExecutionRequest,
    resp: &v1::AcquireExecutionResponse,
) -> Result<(), StoreError> {
    let receipt = resp
        .receipt
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("acquire response missing receipt".into()))?;
    let req_key = req
        .key
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("request key missing".into()))?;
    validate_receipt_common(receipt, req_key, &req.operation_id, &req.store_incarnation)?;
    let Some(v1::execution_operation_receipt::Result::Acquired(ref lease)) = receipt.result else {
        return Err(StoreError::CorruptRecord(
            "acquire receipt must carry acquired lease".into(),
        ));
    };
    validate_lease(lease)?;
    let token = lease.token.as_ref().expect("validated");
    let opts = req
        .options
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("request options missing".into()))?;
    if !same_wf_key_proto(token.key.as_ref(), Some(req_key))
        || token.store_incarnation != req.store_incarnation
        || token.owner_id != opts.owner_id
        || token.acquisition_id != opts.acquisition_id
    {
        return Err(StoreError::CorruptRecord(
            "acquire receipt token identity does not match request".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_renew_response(
    req: &v1::RenewExecutionRequest,
    resp: &v1::RenewExecutionResponse,
) -> Result<(), StoreError> {
    let receipt = resp
        .receipt
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("renew response missing receipt".into()))?;
    let req_token = req
        .token
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("request token missing".into()))?;
    let req_key = req_token
        .key
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("request token key missing".into()))?;
    validate_receipt_common(
        receipt,
        req_key,
        &req.operation_id,
        &req_token.store_incarnation,
    )?;
    let Some(v1::execution_operation_receipt::Result::Renewed(ref lease)) = receipt.result else {
        return Err(StoreError::CorruptRecord(
            "renew receipt must carry renewed lease".into(),
        ));
    };
    validate_lease(lease)?;
    if !same_token_proto(lease.token.as_ref(), Some(req_token)) {
        return Err(StoreError::CorruptRecord(
            "renew receipt token does not match request".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_release_response(
    req: &v1::ReleaseExecutionRequest,
    resp: &v1::ReleaseExecutionResponse,
) -> Result<(), StoreError> {
    let receipt = resp
        .receipt
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("release response missing receipt".into()))?;
    let req_token = req
        .token
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("request token missing".into()))?;
    let req_key = req_token
        .key
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("request token key missing".into()))?;
    validate_receipt_common(
        receipt,
        req_key,
        &req.operation_id,
        &req_token.store_incarnation,
    )?;
    let Some(v1::execution_operation_receipt::Result::Released(ref token)) = receipt.result else {
        return Err(StoreError::CorruptRecord(
            "release receipt must carry released token".into(),
        ));
    };
    if !same_token_proto(Some(token), Some(req_token)) {
        return Err(StoreError::CorruptRecord(
            "release receipt token does not match request".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_apply_mutations_response(
    req: &v1::ApplyExecutionMutationsRequest,
    resp: &v1::ApplyExecutionMutationsResponse,
) -> Result<(), StoreError> {
    let receipt = resp
        .receipt
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("apply response missing receipt".into()))?;
    let req_token = req
        .token
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("request token missing".into()))?;
    let req_key = req_token
        .key
        .as_ref()
        .ok_or_else(|| StoreError::InvalidKey("request token key missing".into()))?;
    validate_receipt_common(
        receipt,
        req_key,
        &req.operation_id,
        &req_token.store_incarnation,
    )?;
    let Some(v1::execution_operation_receipt::Result::Applied(ref applied)) = receipt.result else {
        return Err(StoreError::CorruptRecord(
            "apply receipt must carry applied results".into(),
        ));
    };
    if applied.results.len() != req.mutations.len() {
        return Err(StoreError::CorruptRecord(format!(
            "applied result count {} does not match mutation count {}",
            applied.results.len(),
            req.mutations.len()
        )));
    }
    Ok(())
}

pub(crate) fn validate_get_operation_response(
    req: &v1::GetExecutionOperationRequest,
    resp: &v1::GetExecutionOperationResponse,
) -> Result<(), StoreError> {
    if resp.found != resp.receipt.is_some() {
        return Err(StoreError::CorruptRecord(format!(
            "get execution operation response has found={} with receipt present={}",
            resp.found,
            resp.receipt.is_some()
        )));
    }
    if let Some(ref receipt) = resp.receipt {
        let req_key = req
            .key
            .as_ref()
            .ok_or_else(|| StoreError::InvalidKey("request key missing".into()))?;
        validate_receipt_common(receipt, req_key, &req.operation_id, &req.store_incarnation)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// TransactionalStore
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
struct RunFenceState {
    protected: bool,
    retired: bool,
    generation: u64,
    held: bool,
    owner_id: String,
    acquisition_id: String,
    expires_at: Option<SystemTime>,
}

#[derive(Debug, Clone)]
struct StoredOperation {
    request_sha256: Vec<u8>,
    receipt: v1::ExecutionOperationReceipt,
}

#[derive(Default)]
struct TransactionalState {
    workflows: HashMap<WorkflowKey, v1::WorkflowRecord>,
    activities: HashMap<ActivityKey, v1::ActivityRecord>,
    timers: HashMap<TimerKey, v1::TimerRecord>,
    events: HashMap<EventKey, v1::EventRecord>,
    claims: HashMap<ClaimKey, v1::ClaimRecord>,
    latest: HashMap<(String, String), v1::LatestWorkflowRunPointer>,
    fences: HashMap<WorkflowKey, RunFenceState>,
    operations: HashMap<(WorkflowKey, String), StoredOperation>,
}

type ClockFn = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// In-memory single-transaction atomic store qualified for
/// `FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS`.
#[derive(Clone)]
pub struct TransactionalStore {
    incarnation: String,
    clock: ClockFn,
    max_batch_bytes: usize,
    state: Arc<Mutex<TransactionalState>>,
}

impl Default for TransactionalStore {
    fn default() -> Self {
        Self::new()
    }
}

impl TransactionalStore {
    pub fn new() -> Self {
        Self {
            incarnation: default_incarnation(),
            clock: Arc::new(SystemTime::now),
            max_batch_bytes: DEFAULT_MAX_EXECUTION_BATCH_BYTES,
            state: Arc::new(Mutex::new(TransactionalState::default())),
        }
    }

    pub fn with_store_incarnation(mut self, incarnation: impl Into<String>) -> Self {
        let inc = incarnation.into();
        if !inc.is_empty() {
            self.incarnation = inc;
        }
        self
    }

    pub fn with_clock(mut self, clock: ClockFn) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_max_batch_bytes(mut self, limit: usize) -> Self {
        if limit > 0 {
            self.max_batch_bytes = limit;
        }
        self
    }

    pub fn store_incarnation(&self) -> &str {
        &self.incarnation
    }

    /// Atomically retire an unowned run while retaining its generation tombstone.
    pub fn retire_run(&self, key: &WorkflowKey) -> Result<(), StoreError> {
        key.validate()?;
        let norm = norm_wf_key(key);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = (self.clock)();
        if let Some(fence) = guard.fences.get(&norm)
            && fence.held
            && fence.expires_at.is_some_and(|exp| now < exp)
        {
            return Err(StoreError::ExecutionBusy(format!(
                "run {}/{} has a live execution lease",
                norm.workflow_id, norm.run_id
            )));
        }
        let fence = guard.fences.entry(norm).or_default();
        fence.protected = true;
        fence.retired = true;
        fence.held = false;
        fence.owner_id.clear();
        fence.acquisition_id.clear();
        fence.expires_at = None;
        Ok(())
    }

    /// Advance a run's stored generation tombstone for generation-exhaustion testing.
    pub fn set_generation_for_testing(
        &self,
        key: &WorkflowKey,
        generation: u64,
    ) -> Result<(), StoreError> {
        key.validate()?;
        let norm = norm_wf_key(key);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let fence = guard.fences.entry(norm).or_default();
        fence.protected = true;
        fence.generation = generation;
        Ok(())
    }

    fn check_unprotected(state: &TransactionalState, run: &WorkflowKey) -> Result<(), StoreError> {
        if let Some(fence) = state.fences.get(run) {
            if fence.retired {
                return Err(StoreError::RunRetired(format!(
                    "run {}/{} is retired",
                    run.workflow_id, run.run_id
                )));
            }
            if fence.protected {
                return Err(StoreError::FencedRunProtected(format!(
                    "run {}/{} requires fenced execution authority",
                    run.workflow_id, run.run_id
                )));
            }
        }
        Ok(())
    }

    fn check_live_token<'a>(
        &self,
        state: &'a mut TransactionalState,
        token: &v1::ExecutionToken,
        now: SystemTime,
    ) -> Result<(&'a mut RunFenceState, WorkflowKey), StoreError> {
        if token.store_incarnation != self.incarnation {
            return Err(StoreError::StoreIncarnationMismatch(format!(
                "got {:?}, want {:?}",
                token.store_incarnation, self.incarnation
            )));
        }
        let run = norm_wf_key(&workflow_key_from_proto(
            token.key.as_ref().expect("validated"),
        ));
        let Some(fence) = state.fences.get_mut(&run) else {
            return Err(StoreError::ExecutionFence(format!(
                "run {}/{} has no active lease",
                run.workflow_id, run.run_id
            )));
        };
        if fence.retired {
            return Err(StoreError::RunRetired(format!(
                "run {}/{} is retired",
                run.workflow_id, run.run_id
            )));
        }
        if !fence.held {
            return Err(StoreError::ExecutionFence(
                "execution lease is not held".into(),
            ));
        }
        if fence.generation != token.generation
            || fence.owner_id != token.owner_id
            || fence.acquisition_id != token.acquisition_id
        {
            return Err(StoreError::ExecutionFence(format!(
                "token generation {} does not match active generation {}",
                token.generation, fence.generation
            )));
        }
        let Some(expires_at) = fence.expires_at else {
            return Err(StoreError::ExecutionFence(
                "execution lease has no expiry".into(),
            ));
        };
        if now >= expires_at {
            return Err(StoreError::ExecutionFence(
                "execution lease has expired".into(),
            ));
        }
        Ok((fence, run))
    }

    fn lookup_op(
        state: &TransactionalState,
        run: &WorkflowKey,
        op_id: &str,
        digest: &[u8],
    ) -> Result<Option<v1::ExecutionOperationReceipt>, StoreError> {
        let Some(stored) = state.operations.get(&(run.clone(), op_id.to_string())) else {
            return Ok(None);
        };
        if stored.request_sha256 != digest {
            return Err(StoreError::OperationConflict(format!(
                "operation_id {op_id:?} was already committed with different contents"
            )));
        }
        Ok(Some(stored.receipt.clone()))
    }
}

fn norm_wf_key(key: &WorkflowKey) -> WorkflowKey {
    WorkflowKey {
        namespace: normalized_namespace(&key.namespace).to_string(),
        workflow_id: key.workflow_id.clone(),
        run_id: key.run_id.clone(),
    }
}

fn norm_act_key(key: &ActivityKey) -> ActivityKey {
    ActivityKey {
        namespace: normalized_namespace(&key.namespace).to_string(),
        workflow_id: key.workflow_id.clone(),
        run_id: key.run_id.clone(),
        activity_id: key.activity_id.clone(),
    }
}

fn norm_timer_key(key: &TimerKey) -> TimerKey {
    TimerKey {
        namespace: normalized_namespace(&key.namespace).to_string(),
        workflow_id: key.workflow_id.clone(),
        run_id: key.run_id.clone(),
        timer_id: key.timer_id.clone(),
    }
}

fn norm_event_key(key: &EventKey) -> EventKey {
    EventKey {
        namespace: normalized_namespace(&key.namespace).to_string(),
        workflow_id: key.workflow_id.clone(),
        run_id: key.run_id.clone(),
        event_id: key.event_id.clone(),
    }
}

fn norm_claim_key(key: &ClaimKey) -> ClaimKey {
    ClaimKey {
        namespace: normalized_namespace(&key.namespace).to_string(),
        workflow_id: key.workflow_id.clone(),
        run_id: key.run_id.clone(),
        claim_id: key.claim_id.clone(),
    }
}

fn is_terminal_wf(status: i32) -> bool {
    status == v1::WorkflowStatus::Completed as i32 || status == v1::WorkflowStatus::Failed as i32
}

fn is_terminal_act(status: i32) -> bool {
    status == v1::ActivityStatus::Completed as i32 || status == v1::ActivityStatus::Failed as i32
}

fn status_has_latest(status: i32) -> bool {
    matches!(
        v1::WorkflowStatus::try_from(status),
        Ok(v1::WorkflowStatus::InProgress
            | v1::WorkflowStatus::Completed
            | v1::WorkflowStatus::Failed)
    )
}

fn build_latest_pointer(
    existing: Option<&v1::LatestWorkflowRunPointer>,
    record: &v1::WorkflowRecord,
    now: SystemTime,
) -> Result<Option<v1::LatestWorkflowRunPointer>, StoreError> {
    if !status_has_latest(record.status) {
        return Ok(None);
    }
    let record_time = if is_terminal_wf(record.status) {
        match record.completed_at.as_ref() {
            Some(ts) => system_time_from_proto("completed_at", ts)?,
            None => match record.created_at.as_ref() {
                Some(ts) => system_time_from_proto("created_at", ts)?,
                None => now,
            },
        }
    } else {
        match record.created_at.as_ref() {
            Some(ts) => system_time_from_proto("created_at", ts)?,
            None => now,
        }
    };
    let run_order_time = match record.run_order_time.as_ref() {
        Some(ts) => system_time_from_proto("run_order_time", ts)?,
        None => record_time,
    };
    if let Some(prev) = existing {
        let prev_order = prev
            .run_order_time
            .as_ref()
            .ok_or_else(|| {
                StoreError::CorruptRecord("latest pointer missing run_order_time".into())
            })
            .and_then(|ts| system_time_from_proto("run_order_time", ts))?;
        let prev_rec = prev
            .record_time
            .as_ref()
            .ok_or_else(|| StoreError::CorruptRecord("latest pointer missing record_time".into()))
            .and_then(|ts| system_time_from_proto("record_time", ts))?;
        let replace = if run_order_time != prev_order {
            run_order_time > prev_order
        } else {
            record_time >= prev_rec
        };
        if !replace {
            return Ok(None);
        }
    }
    Ok(Some(v1::LatestWorkflowRunPointer {
        key: record.key.clone(),
        status: record.status,
        record_time: Some(proto_timestamp(record_time)),
        updated_at: Some(proto_timestamp(now)),
        run_order_time: Some(proto_timestamp(run_order_time)),
    }))
}

fn delete_unprotected_run(state: &mut TransactionalState, run: &WorkflowKey) -> u32 {
    let mut deleted = 0u32;
    let before_claims = state.claims.len();
    state.claims.retain(|k, _| {
        !(k.namespace == run.namespace
            && k.workflow_id == run.workflow_id
            && k.run_id == run.run_id)
    });
    deleted += (before_claims - state.claims.len()) as u32;

    let before_acts = state.activities.len();
    state.activities.retain(|k, _| {
        !(k.namespace == run.namespace
            && k.workflow_id == run.workflow_id
            && k.run_id == run.run_id)
    });
    deleted += (before_acts - state.activities.len()) as u32;

    let before_timers = state.timers.len();
    state.timers.retain(|k, _| {
        !(k.namespace == run.namespace
            && k.workflow_id == run.workflow_id
            && k.run_id == run.run_id)
    });
    deleted += (before_timers - state.timers.len()) as u32;

    let before_events = state.events.len();
    state.events.retain(|k, _| {
        !(k.namespace == run.namespace
            && k.workflow_id == run.workflow_id
            && k.run_id == run.run_id)
    });
    deleted += (before_events - state.events.len()) as u32;

    if state.workflows.remove(run).is_some() {
        deleted += 1;
    }
    deleted
}

#[async_trait]
impl Store for TransactionalStore {
    async fn get_store_capabilities(&self) -> Result<v1::GetStoreCapabilitiesResponse, StoreError> {
        Ok(v1::GetStoreCapabilitiesResponse {
            claim_capability: v1::ClaimCapability::CreateOnlyClaims as i32,
            event_delivery_capability: v1::EventDeliveryCapability::CreateOnly as i32,
            fenced_execution_capability: v1::FencedExecutionCapability::AtomicRunMutations as i32,
            fenced_execution_store_incarnation: self.incarnation.clone(),
        })
    }

    async fn acquire_execution(
        &self,
        request: &v1::AcquireExecutionRequest,
    ) -> Result<v1::AcquireExecutionResponse, StoreError> {
        let (run, lease_dur) = validate_acquire_request(request)?;
        let run = norm_wf_key(&run);
        let digest = execution_request_sha256(request);

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if request.store_incarnation != self.incarnation {
            return Err(StoreError::StoreIncarnationMismatch(format!(
                "got {:?}, want {:?}",
                request.store_incarnation, self.incarnation
            )));
        }
        if let Some(existing) = Self::lookup_op(&guard, &run, &request.operation_id, &digest)? {
            if !matches!(
                existing.result,
                Some(v1::execution_operation_receipt::Result::Acquired(_))
            ) {
                return Err(StoreError::OperationConflict(format!(
                    "operation_id {:?} belongs to another operation kind",
                    request.operation_id
                )));
            }
            return Ok(v1::AcquireExecutionResponse {
                receipt: Some(existing),
            });
        }

        let now = (self.clock)();
        let expires_at = now
            .checked_add(lease_dur)
            .ok_or_else(|| StoreError::InvalidKey("lease_duration overflows SystemTime".into()))?;
        if expires_at <= now {
            return Err(StoreError::InvalidKey(
                "lease_duration must advance expiry past store time".into(),
            ));
        }

        if let Some(fence) = guard.fences.get(&run) {
            if fence.retired {
                return Err(StoreError::RunRetired(format!(
                    "run {}/{} is retired",
                    run.workflow_id, run.run_id
                )));
            }
            if fence.held && fence.expires_at.is_some_and(|exp| now < exp) {
                return Err(StoreError::ExecutionBusy(format!(
                    "run {}/{} held by {:?}",
                    run.workflow_id, run.run_id, fence.owner_id
                )));
            }
            if fence.generation >= MAX_EXECUTION_GENERATION {
                return Err(StoreError::GenerationExhausted(format!(
                    "run {}/{} exhausted generation space",
                    run.workflow_id, run.run_id
                )));
            }
        }

        let opts = request.options.as_ref().expect("validated");
        let fence = guard.fences.entry(run.clone()).or_default();
        let next_gen = fence.generation + 1;
        fence.protected = true;
        fence.generation = next_gen;
        fence.held = true;
        fence.owner_id = opts.owner_id.clone();
        fence.acquisition_id = opts.acquisition_id.clone();
        fence.expires_at = Some(expires_at);

        let token = v1::ExecutionToken {
            key: Some(run.to_proto()),
            store_incarnation: self.incarnation.clone(),
            owner_id: opts.owner_id.clone(),
            acquisition_id: opts.acquisition_id.clone(),
            generation: next_gen,
        };
        let lease = v1::ExecutionLease {
            token: Some(token),
            observed_at: Some(proto_timestamp(now)),
            expires_at: Some(proto_timestamp(expires_at)),
        };
        let receipt = v1::ExecutionOperationReceipt {
            key: Some(run.to_proto()),
            operation_id: request.operation_id.clone(),
            request_sha256: digest.clone(),
            store_incarnation: self.incarnation.clone(),
            result: Some(v1::execution_operation_receipt::Result::Acquired(lease)),
        };
        guard.operations.insert(
            (run, request.operation_id.clone()),
            StoredOperation {
                request_sha256: digest,
                receipt: receipt.clone(),
            },
        );
        Ok(v1::AcquireExecutionResponse {
            receipt: Some(receipt),
        })
    }

    async fn renew_execution(
        &self,
        request: &v1::RenewExecutionRequest,
    ) -> Result<v1::RenewExecutionResponse, StoreError> {
        let (run, lease_dur) = validate_renew_request(request)?;
        let run = norm_wf_key(&run);
        let digest = execution_request_sha256(request);
        let req_token = request.token.as_ref().expect("validated");

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if req_token.store_incarnation != self.incarnation {
            return Err(StoreError::StoreIncarnationMismatch(format!(
                "got {:?}, want {:?}",
                req_token.store_incarnation, self.incarnation
            )));
        }
        if let Some(existing) = Self::lookup_op(&guard, &run, &request.operation_id, &digest)? {
            if !matches!(
                existing.result,
                Some(v1::execution_operation_receipt::Result::Renewed(_))
            ) {
                return Err(StoreError::OperationConflict(format!(
                    "operation_id {:?} belongs to another operation kind",
                    request.operation_id
                )));
            }
            return Ok(v1::RenewExecutionResponse {
                receipt: Some(existing),
            });
        }

        let now = (self.clock)();
        let expires_at = now
            .checked_add(lease_dur)
            .ok_or_else(|| StoreError::InvalidKey("lease_duration overflows SystemTime".into()))?;
        let (fence, _) = self.check_live_token(&mut guard, req_token, now)?;
        fence.expires_at = Some(expires_at);

        let mut token = req_token.clone();
        token.key = Some(run.to_proto());
        let lease = v1::ExecutionLease {
            token: Some(token),
            observed_at: Some(proto_timestamp(now)),
            expires_at: Some(proto_timestamp(expires_at)),
        };
        let receipt = v1::ExecutionOperationReceipt {
            key: Some(run.to_proto()),
            operation_id: request.operation_id.clone(),
            request_sha256: digest.clone(),
            store_incarnation: self.incarnation.clone(),
            result: Some(v1::execution_operation_receipt::Result::Renewed(lease)),
        };
        guard.operations.insert(
            (run, request.operation_id.clone()),
            StoredOperation {
                request_sha256: digest,
                receipt: receipt.clone(),
            },
        );
        Ok(v1::RenewExecutionResponse {
            receipt: Some(receipt),
        })
    }

    async fn release_execution(
        &self,
        request: &v1::ReleaseExecutionRequest,
    ) -> Result<v1::ReleaseExecutionResponse, StoreError> {
        let run = norm_wf_key(&validate_release_request(request)?);
        let digest = execution_request_sha256(request);
        let req_token = request.token.as_ref().expect("validated");

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if req_token.store_incarnation != self.incarnation {
            return Err(StoreError::StoreIncarnationMismatch(format!(
                "got {:?}, want {:?}",
                req_token.store_incarnation, self.incarnation
            )));
        }
        if let Some(existing) = Self::lookup_op(&guard, &run, &request.operation_id, &digest)? {
            if !matches!(
                existing.result,
                Some(v1::execution_operation_receipt::Result::Released(_))
            ) {
                return Err(StoreError::OperationConflict(format!(
                    "operation_id {:?} belongs to another operation kind",
                    request.operation_id
                )));
            }
            return Ok(v1::ReleaseExecutionResponse {
                receipt: Some(existing),
            });
        }

        let now = (self.clock)();
        let (fence, _) = self.check_live_token(&mut guard, req_token, now)?;
        fence.held = false;
        fence.owner_id.clear();
        fence.acquisition_id.clear();
        fence.expires_at = None;

        let mut token = req_token.clone();
        token.key = Some(run.to_proto());
        let receipt = v1::ExecutionOperationReceipt {
            key: Some(run.to_proto()),
            operation_id: request.operation_id.clone(),
            request_sha256: digest.clone(),
            store_incarnation: self.incarnation.clone(),
            result: Some(v1::execution_operation_receipt::Result::Released(token)),
        };
        guard.operations.insert(
            (run, request.operation_id.clone()),
            StoredOperation {
                request_sha256: digest,
                receipt: receipt.clone(),
            },
        );
        Ok(v1::ReleaseExecutionResponse {
            receipt: Some(receipt),
        })
    }

    async fn apply_execution_mutations(
        &self,
        request: &v1::ApplyExecutionMutationsRequest,
    ) -> Result<v1::ApplyExecutionMutationsResponse, StoreError> {
        let run = norm_wf_key(&validate_apply_mutations_request(
            request,
            self.max_batch_bytes,
        )?);
        let digest = apply_mutations_request_sha256(request);
        let req_token = request.token.as_ref().expect("validated");

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if req_token.store_incarnation != self.incarnation {
            return Err(StoreError::StoreIncarnationMismatch(format!(
                "got {:?}, want {:?}",
                req_token.store_incarnation, self.incarnation
            )));
        }
        if let Some(existing) = Self::lookup_op(&guard, &run, &request.operation_id, &digest)? {
            if !matches!(
                existing.result,
                Some(v1::execution_operation_receipt::Result::Applied(_))
            ) {
                return Err(StoreError::OperationConflict(format!(
                    "operation_id {:?} belongs to another operation kind",
                    request.operation_id
                )));
            }
            return Ok(v1::ApplyExecutionMutationsResponse {
                receipt: Some(existing),
            });
        }

        let now = (self.clock)();
        let _ = self.check_live_token(&mut guard, req_token, now)?;

        // Copy-on-write staging: if any mutation fails, committed state is untouched.
        let mut staged_wf: HashMap<WorkflowKey, Option<v1::WorkflowRecord>> = HashMap::new();
        let mut staged_act: HashMap<ActivityKey, Option<v1::ActivityRecord>> = HashMap::new();
        let mut staged_tim: HashMap<TimerKey, Option<v1::TimerRecord>> = HashMap::new();
        let mut staged_ev: HashMap<EventKey, Option<v1::EventRecord>> = HashMap::new();
        let mut staged_latest: HashMap<(String, String), v1::LatestWorkflowRunPointer> =
            HashMap::new();
        let mut results = Vec::with_capacity(request.mutations.len());

        for mutation in &request.mutations {
            match mutation.mutation.as_ref() {
                Some(v1::execution_mutation::Mutation::PutWorkflow(rec)) => {
                    let mut cloned = rec.clone();
                    let wk = norm_wf_key(&workflow_key_from_proto(
                        cloned.key.as_ref().expect("validated"),
                    ));
                    cloned.key = Some(wk.to_proto());
                    let prior = staged_wf
                        .get(&wk)
                        .map(|o| o.as_ref())
                        .unwrap_or_else(|| guard.workflows.get(&wk));
                    if let Some(p) = prior
                        && is_terminal_wf(p.status)
                    {
                        return Err(StoreError::TerminalImmutable(format!(
                            "workflow {}/{} is already terminal",
                            wk.workflow_id, wk.run_id
                        )));
                    }
                    let existed = prior.is_some();
                    let ptr_key = (wk.namespace.clone(), wk.workflow_id.clone());
                    let prev_ptr = staged_latest
                        .get(&ptr_key)
                        .or_else(|| guard.latest.get(&ptr_key));
                    if let Some(ptr) = build_latest_pointer(prev_ptr, &cloned, now)? {
                        staged_latest.insert(ptr_key, ptr);
                    }
                    staged_wf.insert(wk, Some(cloned));
                    results.push(v1::ExecutionMutationResult { existed });
                }
                Some(v1::execution_mutation::Mutation::PutActivity(rec)) => {
                    let mut cloned = rec.clone();
                    let ak = norm_act_key(&activity_key_from_proto(
                        cloned.key.as_ref().expect("validated"),
                    ));
                    cloned.key = Some(ak.to_proto());
                    let prior = staged_act
                        .get(&ak)
                        .map(|o| o.as_ref())
                        .unwrap_or_else(|| guard.activities.get(&ak));
                    if let Some(p) = prior
                        && is_terminal_act(p.status)
                    {
                        return Err(StoreError::TerminalImmutable(format!(
                            "activity {} is already terminal",
                            ak.activity_id
                        )));
                    }
                    let existed = prior.is_some();
                    staged_act.insert(ak, Some(cloned));
                    results.push(v1::ExecutionMutationResult { existed });
                }
                Some(v1::execution_mutation::Mutation::PutTimer(rec)) => {
                    let mut cloned = rec.clone();
                    let tk = norm_timer_key(&timer_key_from_proto(
                        cloned.key.as_ref().expect("validated"),
                    ));
                    cloned.key = Some(tk.to_proto());
                    let prior = staged_tim
                        .get(&tk)
                        .map(|o| o.as_ref())
                        .unwrap_or_else(|| guard.timers.get(&tk));
                    let existed = prior.is_some();
                    staged_tim.insert(tk, Some(cloned));
                    results.push(v1::ExecutionMutationResult { existed });
                }
                Some(v1::execution_mutation::Mutation::PutEvent(rec)) => {
                    let mut cloned = rec.clone();
                    let ek = norm_event_key(&event_key_from_proto(
                        cloned.key.as_ref().expect("validated"),
                    ));
                    cloned.key = Some(ek.to_proto());
                    let prior = staged_ev
                        .get(&ek)
                        .map(|o| o.as_ref())
                        .unwrap_or_else(|| guard.events.get(&ek));
                    let existed = prior.is_some();
                    staged_ev.insert(ek, Some(cloned));
                    results.push(v1::ExecutionMutationResult { existed });
                }
                Some(v1::execution_mutation::Mutation::DeleteWorkflow(k)) => {
                    let wk = norm_wf_key(&workflow_key_from_proto(k));
                    let prior = staged_wf
                        .get(&wk)
                        .map(|o| o.as_ref())
                        .unwrap_or_else(|| guard.workflows.get(&wk));
                    if let Some(p) = prior
                        && is_terminal_wf(p.status)
                    {
                        return Err(StoreError::TerminalImmutable(format!(
                            "cannot delete terminal workflow {}/{}",
                            wk.workflow_id, wk.run_id
                        )));
                    }
                    let existed = prior.is_some();
                    staged_wf.insert(wk, None);
                    results.push(v1::ExecutionMutationResult { existed });
                }
                Some(v1::execution_mutation::Mutation::DeleteActivity(k)) => {
                    let ak = norm_act_key(&activity_key_from_proto(k));
                    let prior = staged_act
                        .get(&ak)
                        .map(|o| o.as_ref())
                        .unwrap_or_else(|| guard.activities.get(&ak));
                    if let Some(p) = prior
                        && is_terminal_act(p.status)
                    {
                        return Err(StoreError::TerminalImmutable(format!(
                            "cannot delete terminal activity {}",
                            ak.activity_id
                        )));
                    }
                    let existed = prior.is_some();
                    staged_act.insert(ak, None);
                    results.push(v1::ExecutionMutationResult { existed });
                }
                Some(v1::execution_mutation::Mutation::DeleteTimer(k)) => {
                    let tk = norm_timer_key(&timer_key_from_proto(k));
                    let prior = staged_tim
                        .get(&tk)
                        .map(|o| o.as_ref())
                        .unwrap_or_else(|| guard.timers.get(&tk));
                    let existed = prior.is_some();
                    staged_tim.insert(tk, None);
                    results.push(v1::ExecutionMutationResult { existed });
                }
                Some(v1::execution_mutation::Mutation::DeleteEvent(k)) => {
                    let ek = norm_event_key(&event_key_from_proto(k));
                    let prior = staged_ev
                        .get(&ek)
                        .map(|o| o.as_ref())
                        .unwrap_or_else(|| guard.events.get(&ek));
                    let existed = prior.is_some();
                    staged_ev.insert(ek, None);
                    results.push(v1::ExecutionMutationResult { existed });
                }
                None => {
                    return Err(StoreError::InvalidKey(
                        "mutation variant is required".into(),
                    ));
                }
            }
        }

        // Single atomic commit.
        for (k, v) in staged_wf {
            match v {
                Some(r) => {
                    guard.workflows.insert(k, r);
                }
                None => {
                    guard.workflows.remove(&k);
                }
            }
        }
        for (k, v) in staged_act {
            match v {
                Some(r) => {
                    guard.activities.insert(k, r);
                }
                None => {
                    guard.activities.remove(&k);
                }
            }
        }
        for (k, v) in staged_tim {
            match v {
                Some(r) => {
                    guard.timers.insert(k, r);
                }
                None => {
                    guard.timers.remove(&k);
                }
            }
        }
        for (k, v) in staged_ev {
            match v {
                Some(r) => {
                    guard.events.insert(k, r);
                }
                None => {
                    guard.events.remove(&k);
                }
            }
        }
        for (k, v) in staged_latest {
            guard.latest.insert(k, v);
        }

        let receipt = v1::ExecutionOperationReceipt {
            key: Some(run.to_proto()),
            operation_id: request.operation_id.clone(),
            request_sha256: digest.clone(),
            store_incarnation: self.incarnation.clone(),
            result: Some(v1::execution_operation_receipt::Result::Applied(
                v1::ExecutionMutationResults { results },
            )),
        };
        guard.operations.insert(
            (run, request.operation_id.clone()),
            StoredOperation {
                request_sha256: digest,
                receipt: receipt.clone(),
            },
        );
        Ok(v1::ApplyExecutionMutationsResponse {
            receipt: Some(receipt),
        })
    }

    async fn get_execution_operation(
        &self,
        request: &v1::GetExecutionOperationRequest,
    ) -> Result<v1::GetExecutionOperationResponse, StoreError> {
        let run = norm_wf_key(&validate_get_operation_request(request)?);
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if request.store_incarnation != self.incarnation {
            return Err(StoreError::StoreIncarnationMismatch(format!(
                "got {:?}, want {:?}",
                request.store_incarnation, self.incarnation
            )));
        }
        match guard.operations.get(&(run, request.operation_id.clone())) {
            Some(stored) => Ok(v1::GetExecutionOperationResponse {
                found: true,
                receipt: Some(stored.receipt.clone()),
            }),
            None => Ok(v1::GetExecutionOperationResponse {
                found: false,
                receipt: None,
            }),
        }
    }

    async fn get_workflow(
        &self,
        key: &WorkflowKey,
    ) -> Result<Option<v1::WorkflowRecord>, StoreError> {
        key.validate()?;
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.workflows.get(&norm_wf_key(key)).cloned())
    }

    async fn put_workflow(&self, record: &v1::WorkflowRecord) -> Result<(), StoreError> {
        let key = norm_wf_key(&validate_workflow_record(record, None)?);
        let mut cloned = record.clone();
        cloned.key = Some(key.to_proto());
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::check_unprotected(&guard, &key)?;
        let now = (self.clock)();
        let ptr_key = (key.namespace.clone(), key.workflow_id.clone());
        if let Some(ptr) = build_latest_pointer(guard.latest.get(&ptr_key), &cloned, now)? {
            guard.latest.insert(ptr_key, ptr);
        }
        guard.workflows.insert(key, cloned);
        Ok(())
    }

    async fn get_latest_workflow_run(
        &self,
        namespace: &str,
        workflow_id: &str,
    ) -> Result<Option<v1::LatestWorkflowRunPointer>, StoreError> {
        let ns = normalized_namespace(namespace).to_string();
        validate_component("namespace", &ns, true)?;
        validate_component("workflow_id", workflow_id, true)?;
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ptr) = guard.latest.get(&(ns, workflow_id.to_string())) else {
            return Ok(None);
        };
        let Some(ref ref_proto) = ptr.key else {
            return Ok(None);
        };
        let ref_key = norm_wf_key(&workflow_key_from_proto(ref_proto));
        let wf = guard.workflows.get(&ref_key);
        if !validate_latest_pointer_reference(ptr, wf)? {
            return Ok(None);
        }
        Ok(Some(ptr.clone()))
    }

    async fn list_workflows(
        &self,
        namespace: &str,
        workflow_id: &str,
        status: v1::WorkflowStatus,
    ) -> Result<Vec<v1::WorkflowRecord>, StoreError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<v1::WorkflowRecord> = guard
            .workflows
            .iter()
            .filter(|(k, rec)| {
                (namespace.is_empty() || k.namespace == namespace)
                    && (workflow_id.is_empty() || k.workflow_id == workflow_id)
                    && (status == v1::WorkflowStatus::Unspecified || rec.status == status as i32)
            })
            .map(|(_, rec)| rec.clone())
            .collect();
        out.sort_by(|a, b| {
            let ka = a.key.as_ref();
            let kb = b.key.as_ref();
            (
                ka.map(|k| k.namespace.as_str()),
                ka.map(|k| k.workflow_id.as_str()),
                ka.map(|k| k.run_id.as_str()),
            )
                .cmp(&(
                    kb.map(|k| k.namespace.as_str()),
                    kb.map(|k| k.workflow_id.as_str()),
                    kb.map(|k| k.run_id.as_str()),
                ))
        });
        Ok(out)
    }

    async fn delete_workflow(&self, key: &WorkflowKey) -> Result<bool, StoreError> {
        key.validate()?;
        let norm = norm_wf_key(key);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::check_unprotected(&guard, &norm)?;
        Ok(guard.workflows.remove(&norm).is_some())
    }

    async fn delete_run(&self, key: &WorkflowKey) -> Result<u32, StoreError> {
        key.validate()?;
        let norm = norm_wf_key(key);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::check_unprotected(&guard, &norm)?;
        Ok(delete_unprotected_run(&mut guard, &norm))
    }

    async fn get_activity(
        &self,
        key: &ActivityKey,
    ) -> Result<Option<v1::ActivityRecord>, StoreError> {
        key.validate()?;
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.activities.get(&norm_act_key(key)).cloned())
    }

    async fn put_activity(&self, record: &v1::ActivityRecord) -> Result<(), StoreError> {
        let key = norm_act_key(&validate_activity_record(record, None)?);
        let mut cloned = record.clone();
        cloned.key = Some(key.to_proto());
        let run = WorkflowKey {
            namespace: key.namespace.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
        };
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::check_unprotected(&guard, &run)?;
        guard.activities.insert(key, cloned);
        Ok(())
    }

    async fn list_activities(
        &self,
        key: &WorkflowKey,
    ) -> Result<Vec<v1::ActivityRecord>, StoreError> {
        key.validate()?;
        let run = norm_wf_key(key);
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<v1::ActivityRecord> = guard
            .activities
            .iter()
            .filter(|(k, _)| {
                k.namespace == run.namespace
                    && k.workflow_id == run.workflow_id
                    && k.run_id == run.run_id
            })
            .map(|(_, rec)| rec.clone())
            .collect();
        out.sort_by(|a, b| {
            a.key
                .as_ref()
                .map(|k| k.activity_id.as_str())
                .cmp(&b.key.as_ref().map(|k| k.activity_id.as_str()))
        });
        Ok(out)
    }

    async fn delete_activity(&self, key: &ActivityKey) -> Result<bool, StoreError> {
        key.validate()?;
        let norm = norm_act_key(key);
        let run = WorkflowKey {
            namespace: norm.namespace.clone(),
            workflow_id: norm.workflow_id.clone(),
            run_id: norm.run_id.clone(),
        };
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::check_unprotected(&guard, &run)?;
        Ok(guard.activities.remove(&norm).is_some())
    }

    async fn get_timer(&self, key: &TimerKey) -> Result<Option<v1::TimerRecord>, StoreError> {
        key.validate()?;
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.timers.get(&norm_timer_key(key)).cloned())
    }

    async fn put_timer(&self, record: &v1::TimerRecord) -> Result<(), StoreError> {
        let key = norm_timer_key(&validate_timer_record(record, None)?);
        let mut cloned = record.clone();
        cloned.key = Some(key.to_proto());
        let run = WorkflowKey {
            namespace: key.namespace.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
        };
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::check_unprotected(&guard, &run)?;
        guard.timers.insert(key, cloned);
        Ok(())
    }

    async fn list_timers(
        &self,
        key: &WorkflowKey,
        status: v1::TimerStatus,
    ) -> Result<Vec<v1::TimerRecord>, StoreError> {
        key.validate()?;
        let run = norm_wf_key(key);
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<v1::TimerRecord> = guard
            .timers
            .iter()
            .filter(|(k, rec)| {
                k.namespace == run.namespace
                    && k.workflow_id == run.workflow_id
                    && k.run_id == run.run_id
                    && (status == v1::TimerStatus::Unspecified || rec.status == status as i32)
            })
            .map(|(_, rec)| rec.clone())
            .collect();
        out.sort_by(|a, b| {
            a.key
                .as_ref()
                .map(|k| k.timer_id.as_str())
                .cmp(&b.key.as_ref().map(|k| k.timer_id.as_str()))
        });
        Ok(out)
    }

    async fn delete_timer(&self, key: &TimerKey) -> Result<bool, StoreError> {
        key.validate()?;
        let norm = norm_timer_key(key);
        let run = WorkflowKey {
            namespace: norm.namespace.clone(),
            workflow_id: norm.workflow_id.clone(),
            run_id: norm.run_id.clone(),
        };
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::check_unprotected(&guard, &run)?;
        Ok(guard.timers.remove(&norm).is_some())
    }

    async fn get_event(&self, key: &EventKey) -> Result<Option<v1::EventRecord>, StoreError> {
        key.validate()?;
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.events.get(&norm_event_key(key)).cloned())
    }

    async fn put_event(&self, record: &v1::EventRecord) -> Result<(), StoreError> {
        let key = norm_event_key(&validate_event_record(record, None)?);
        let mut cloned = record.clone();
        cloned.key = Some(key.to_proto());
        let run = WorkflowKey {
            namespace: key.namespace.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
        };
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::check_unprotected(&guard, &run)?;
        guard.events.insert(key, cloned);
        Ok(())
    }

    async fn deliver_event(
        &self,
        record: &v1::EventRecord,
    ) -> Result<v1::EventDeliveryDisposition, StoreError> {
        let key = norm_event_key(&validate_event_delivery_record(record, None)?);
        let mut cloned = record.clone();
        cloned.key = Some(key.to_proto());
        let run = WorkflowKey {
            namespace: key.namespace.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
        };
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.fences.get(&run).is_some_and(|f| f.retired) {
            return Err(StoreError::RunRetired(format!(
                "run {}/{} is retired",
                run.workflow_id, run.run_id
            )));
        }
        if let Some(existing) = guard.events.get(&key) {
            validate_event_delivery_record(existing, Some(&key))?;
            if existing.key == cloned.key && existing.payload == cloned.payload {
                return Ok(v1::EventDeliveryDisposition::Idempotent);
            }
            return Err(StoreError::EventConflict(format!(
                "event {}/{}/{} already contains a different payload",
                key.workflow_id, key.run_id, key.event_id
            )));
        }
        guard.events.insert(key, cloned);
        Ok(v1::EventDeliveryDisposition::Created)
    }

    async fn list_events(&self, key: &WorkflowKey) -> Result<Vec<v1::EventRecord>, StoreError> {
        key.validate()?;
        let run = norm_wf_key(key);
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<v1::EventRecord> = guard
            .events
            .iter()
            .filter(|(k, _)| {
                k.namespace == run.namespace
                    && k.workflow_id == run.workflow_id
                    && k.run_id == run.run_id
            })
            .map(|(_, rec)| rec.clone())
            .collect();
        out.sort_by(|a, b| {
            a.key
                .as_ref()
                .map(|k| k.event_id.as_str())
                .cmp(&b.key.as_ref().map(|k| k.event_id.as_str()))
        });
        Ok(out)
    }

    async fn delete_event(&self, key: &EventKey) -> Result<bool, StoreError> {
        key.validate()?;
        let norm = norm_event_key(key);
        let run = WorkflowKey {
            namespace: norm.namespace.clone(),
            workflow_id: norm.workflow_id.clone(),
            run_id: norm.run_id.clone(),
        };
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::check_unprotected(&guard, &run)?;
        Ok(guard.events.remove(&norm).is_some())
    }

    async fn get_claim(&self, key: &ClaimKey) -> Result<Option<v1::ClaimRecord>, StoreError> {
        key.validate()?;
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.claims.get(&norm_claim_key(key)).cloned())
    }

    async fn try_create_claim(&self, record: &v1::ClaimRecord) -> Result<bool, StoreError> {
        let key = norm_claim_key(&validate_claim_record(record, None)?);
        let mut cloned = record.clone();
        cloned.key = Some(key.to_proto());
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if key.workflow_id != reserved_names::CONCURRENCY_WORKFLOW_ID {
            Self::check_unprotected(
                &guard,
                &WorkflowKey {
                    namespace: key.namespace.clone(),
                    workflow_id: key.workflow_id.clone(),
                    run_id: key.run_id.clone(),
                },
            )?;
        }
        if guard.claims.contains_key(&key) {
            return Ok(false);
        }
        guard.claims.insert(key, cloned);
        Ok(true)
    }

    async fn list_claims(&self, key: &WorkflowKey) -> Result<Vec<v1::ClaimRecord>, StoreError> {
        key.validate()?;
        let run = norm_wf_key(key);
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<v1::ClaimRecord> = guard
            .claims
            .iter()
            .filter(|(k, _)| {
                k.namespace == run.namespace
                    && k.workflow_id == run.workflow_id
                    && k.run_id == run.run_id
            })
            .map(|(_, rec)| rec.clone())
            .collect();
        out.sort_by(|a, b| {
            a.key
                .as_ref()
                .map(|k| k.claim_id.as_str())
                .cmp(&b.key.as_ref().map(|k| k.claim_id.as_str()))
        });
        Ok(out)
    }

    async fn delete_claim(&self, key: &ClaimKey) -> Result<bool, StoreError> {
        key.validate()?;
        let norm = norm_claim_key(key);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if norm.workflow_id != reserved_names::CONCURRENCY_WORKFLOW_ID {
            Self::check_unprotected(
                &guard,
                &WorkflowKey {
                    namespace: norm.namespace.clone(),
                    workflow_id: norm.workflow_id.clone(),
                    run_id: norm.run_id.clone(),
                },
            )?;
        }
        Ok(guard.claims.remove(&norm).is_some())
    }

    async fn sweep(
        &self,
        namespace: &str,
        now: SystemTime,
        max_age: Duration,
    ) -> Result<u32, StoreError> {
        if max_age.is_zero() {
            return Err(StoreError::InvalidKey("max_age must be positive".into()));
        }
        let cutoff = now.checked_sub(max_age).unwrap_or(UNIX_EPOCH);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut candidates = Vec::new();
        for (k, wf) in &guard.workflows {
            if !namespace.is_empty() && k.namespace != namespace {
                continue;
            }
            if wf.status != v1::WorkflowStatus::Completed as i32 {
                continue;
            }
            let Some(ref comp_ts) = wf.completed_at else {
                continue;
            };
            if system_time_from_proto("completed_at", comp_ts)? > cutoff {
                continue;
            }
            Self::check_unprotected(&guard, k)?;
            candidates.push(k.clone());
        }
        let mut deleted = 0u32;
        for key in candidates {
            let _ = delete_unprotected_run(&mut guard, &key);
            deleted += 1;
        }
        Ok(deleted)
    }

    async fn due_timers(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError> {
        if !namespace.is_empty() {
            validate_component("namespace", namespace, true)?;
        }
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut due = Vec::new();
        for (k, timer) in &guard.timers {
            if !namespace.is_empty() && k.namespace != namespace {
                continue;
            }
            if timer.status != v1::TimerStatus::Scheduled as i32 {
                continue;
            }
            let Some(ref fire_ts) = timer.fire_at else {
                continue;
            };
            if system_time_from_proto("fire_at", fire_ts)? > now {
                continue;
            }
            let wf_key = WorkflowKey {
                namespace: k.namespace.clone(),
                workflow_id: k.workflow_id.clone(),
                run_id: k.run_id.clone(),
            };
            let Some(wf) = guard.workflows.get(&wf_key) else {
                continue;
            };
            if wf.status != v1::WorkflowStatus::InProgress as i32 {
                continue;
            }
            due.push(DueTimer {
                key: k.clone(),
                record: timer.clone(),
                workflow: wf.clone(),
            });
        }
        due.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(due)
    }
}

#[async_trait]
impl QueryStore for TransactionalStore {
    async fn query_workflows(
        &self,
        request: &v1::ListWorkflowsRequest,
    ) -> Result<v1::ListWorkflowsResponse, StoreError> {
        let status =
            v1::WorkflowStatus::try_from(request.status).unwrap_or(v1::WorkflowStatus::Unspecified);
        let records = self
            .list_workflows(&request.namespace, &request.workflow_id, status)
            .await?;
        Ok(v1::ListWorkflowsResponse {
            records,
            next_page_token: String::new(),
        })
    }

    async fn query_activities(
        &self,
        request: &v1::RecordQueryServiceListActivitiesRequest,
    ) -> Result<v1::RecordQueryServiceListActivitiesResponse, StoreError> {
        let status =
            v1::ActivityStatus::try_from(request.status).unwrap_or(v1::ActivityStatus::Unspecified);
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let records: Vec<v1::ActivityRecord> = guard
            .activities
            .iter()
            .filter(|(k, rec)| {
                (request.namespace.is_empty() || k.namespace == request.namespace)
                    && (request.workflow_id.is_empty() || k.workflow_id == request.workflow_id)
                    && (request.run_id.is_empty() || k.run_id == request.run_id)
                    && (status == v1::ActivityStatus::Unspecified || rec.status == status as i32)
            })
            .map(|(_, rec)| rec.clone())
            .collect();
        Ok(v1::RecordQueryServiceListActivitiesResponse {
            records,
            next_page_token: String::new(),
        })
    }

    async fn query_sweep(
        &self,
        namespace: &str,
        now: SystemTime,
        max_age: Duration,
    ) -> Result<u32, StoreError> {
        self.sweep(namespace, now, max_age).await
    }

    async fn query_due_timers(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError> {
        self.due_timers(namespace, now).await
    }
}

#[cfg(test)]
mod tests {
    use super::sha256;

    #[test]
    fn sha256_matches_nist_vectors() {
        let empty = sha256(b"");
        let empty_hex: String = empty.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            empty_hex,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        let abc = sha256(b"abc");
        let abc_hex: String = abc.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            abc_hex,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
