// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

use raw_cpuid::{
    ApmInfo, CpuId, CpuIdDump, CpuIdResult, CpuIdWriter,
    ExtendedFeatureIdentification2, ExtendedFeatures,
    ExtendedProcessorFeatureIdentifiers, ExtendedState, ExtendedStateInfo,
    ExtendedTopologyLevel, FeatureInfo, L1CacheTlbInfo, L2And3CacheTlbInfo,
    MonitorMwaitInfo, PerformanceOptimizationInfo,
    ProcessorCapacityAndFeatureInfo, ProcessorTopologyInfo, SvmFeatures,
    ThermalPowerInfo, Tlb1gbPageInfo, Vendor, VendorInfo,
};
use sled_agent_client::types::CpuidEntry;
use thiserror::Error;

/// Some kind of error while instantiating a CPU platform.
#[derive(Error, Debug)]
pub enum CpuPlatformError {
    #[error(
        "\"{param}\" resulted in an out-of-range value \
         for leaf {leaf:08x} field {field}"
    )]
    OutOfRange { leaf: u32, field: &'static str, param: &'static str },
}

/// Check if `target` describes a processor that agrees with `base` on
/// architectural behaviors defined in CPUID leaves.
///
/// Arguably this should live in a crate outside Omicron which is used by both
/// Omicron and Propolis. Perhaps the Oxide fork of `rust-cpuid`. It's here to
/// sketch the logic and expected to move later.
///
/// NOTE: This does *not currently check ISA extensions or other feature
/// compatibility*. It assumes that the CPUID profiles are already known to be
/// feature-compatibile ahead of time. Instead, this is to check details like
/// "`clflush` operates on the same number of words".
#[allow(dead_code)]
pub fn functionally_same(base: CpuIdDump, target: CpuIdDump) -> bool {
    let base = CpuId::with_cpuid_reader(base);
    let target = CpuId::with_cpuid_reader(target);

    match (base.get_feature_info(), target.get_feature_info()) {
        (Some(base_info), Some(target_info)) => {
            let base_clflush_size = base_info.cflush_cache_line_size();
            let target_clflush_size = target_info.cflush_cache_line_size();
            if base_clflush_size != target_clflush_size {
                return false;
            }
        }
        (Some(_), None) | (None, Some(_)) | (None, None) => {
            // TODO: Might be able to tolerate these cases in practice, but
            // realistically we should never be here.
            return false;
        }
    }
    match (
        base.get_processor_capacity_feature_info(),
        target.get_processor_capacity_feature_info(),
    ) {
        (Some(base_info), Some(target_info)) => {
            if base_info.physical_address_bits()
                < target_info.physical_address_bits()
            {
                return false;
            }

            if base_info.linear_address_bits()
                < target_info.linear_address_bits()
            {
                return false;
            }

            // TODO: this probably could be a `<` relationship like above, but
            // I'm not so familiar here and am being stricter because of it.
            if base_info.guest_physical_address_bits()
                != target_info.guest_physical_address_bits()
            {
                return false;
            }

            if base_info.invlpgb_max_pages() < target_info.invlpgb_max_pages() {
                return false;
            }

            // TODO: really having a max RDPRU ID of anything more than 0 is
            // sketchy...
            if base_info.max_rdpru_id() < target_info.max_rdpru_id() {
                return false;
            }
        }
        _ => {
            // TODO: Probably can tolerate `target` not having this leaf, but we
            // won't be here in practice.
            return false;
        }
    }

    // Disagreements in this leaf likely only result in suboptimal performance,
    // rather than architectural misunderstanding. A permissive comparison would
    // overlook differences here.
    match (
        base.get_performance_optimization_info(),
        target.get_performance_optimization_info(),
    ) {
        (Some(base_info), Some(target_info)) => {
            if base_info.has_movu() != target_info.has_movu() {
                return false;
            }

            // TODO: this could be more precise; if the base has fp256 and the
            // target has fp128, that's probably fine. Likewise, if the base has
            // fp512 and the target has a smaller width, claiming the FPU
            // datapath is narrower than it really is, is probably fine.
            if base_info.has_fp256() != target_info.has_fp256() {
                return false;
            }

            // TODO: same as above: we probably just need to require "base" has
            // the same or wider FPU datapath than "target"
            if base_info.has_fp512() != target_info.has_fp512() {
                return false;
            }
        }
        _ => {
            // Specific cases here may be acceptable, but for expediency (and
            // because we don't intend to support vCPUs whose profiles would not
            // have this leaf), just bail here.
            return false;
        }
    }

    // Bits checked here describe architectural behavior. If they differ, the
    // base CPU will behave differently than the target wants to see.
    //
    // It may be okay in some cases to allow these to differ, but take a
    // conservative approach until we need otherwise.
    match (
        base.get_extended_feature_identification_2(),
        target.get_extended_feature_identification_2(),
    ) {
        (Some(base_info), Some(target_info)) => {
            if base_info.has_no_nested_data_bp()
                != target_info.has_no_nested_data_bp()
            {
                return false;
            }

            if base_info.has_lfence_always_serializing()
                != target_info.has_lfence_always_serializing()
            {
                return false;
            }

            if base_info.has_null_select_clears_base()
                != target_info.has_null_select_clears_base()
            {
                return false;
            }
        }
        _ => {
            return false;
        }
    }

    // TODO: really not sure if we should include things like cache
    // hierarchy/core topology information here. Misrepresenting the actual
    // system can result in cache-sized buffers being sized incorrectly (or at
    // least suboptimally). If the processor caches do not match the reported
    // topology, software that tries to use the topology to flush caches by
    // flushing each set individually would not behave correctly; if caches are
    // larger than reported, such a manual flushing procedure would not actually
    // flush the whole cache. Anyone doing this *really* should use WBINVD (or
    // INVD) anyway.

    true
}

const CACHE_LINE_SIZE: u32 = 0x40;

// CPU platforms currently describe Milan and Turin, with no specific platform
// for Dense Turin.
const VCPU_PER_CCD: u16 = 16;
const L3_KB_PER_CCD: u32 = 32 * 1024;
// Beyond this Milan/Turin-like 2MiB/vCPU figure being wrong on Dense Turin, the
// actual cache size seen by a guest can be seen to differ between leaves
// 8000_0006 and 8000_001D. 8000_0006, when referencing 8000_001D in `L3Assoc`,
// includes a package-wide count for `L3Size`, even while 8000_001D's
// description of L3 is clearly scoped to one L3 cache (e.g. one CCD).
//
// This is not entirely obvious from the APM's "third level cache
// characteristics shared by all logical processors in the package", as you may
// read "shared" to mean "same on all", rather than the seemingly-intended
// "union of all". The discrepancy may be defensible, in APM terms, because such
// cases have 8000_0006's L3 associativity set to "Value for all fields should
// be determined from Fn8000_001D".
//
// In any case, take care to consider how many vCPUs share the L3 cache
// description when computing a size based off of this constant.
//
// PS: Did you know const From is not stable? (as of Rust 1.99.1)
const L3_KB_PER_VCPU: u32 = L3_KB_PER_CCD / VCPU_PER_CCD as u32;

/// The Platonic ideal Milan. This is what we would "like" to define as "The
/// Milan vCPU platform" absent any other constraints. This is a slightly
/// slimmer version of the Milan platform defined in RFD 314, with
/// justifications there.
///
/// Notably, this avoids describing individual processor SKUs' characteristics,
/// where possible.  This CPUID configuration as-is is untested; guests may not
/// boot, this may be too reductive, etc.
fn milan_ideal() -> CpuIdDump {
    let mut cpuid = CpuId::with_cpuid_reader(CpuIdDump::new());
    let leaf = VendorInfo::amd();
    cpuid.set_vendor_info(Some(leaf)).expect("can set leaf 0");
    cpuid
        .set_extended_function_info(Some(leaf))
        .expect("can set leaf 8000_0000h");

    let mut leaf = FeatureInfo::new(Vendor::Amd);

    // Set up EAX: Family 19h model 1h.
    leaf.set_extended_family_id(0xA);
    leaf.set_base_family_id(0x0F);
    leaf.set_base_model_id(0x01);
    leaf.set_stepping_id(0x01);

    // Set up EBX
    leaf.set_brand_index(0);
    leaf.set_cflush_cache_line_size(8); // 8 quadwords (64 bytes)
    // This and max logical processor ID are populated dynamically.
    leaf.set_initial_local_apic_id(0);
    leaf.set_max_logical_processor_ids(0);

    // Set up ECX
    leaf.set_sse3(true);
    leaf.set_pclmulqdq(true);
    leaf.set_ds_area(false);
    leaf.set_monitor_mwait(false);

    leaf.set_cpl(false);
    leaf.set_vmx(false);
    leaf.set_smx(false);
    leaf.set_eist(false);

    leaf.set_tm2(false);
    leaf.set_ssse3(true);
    leaf.set_cnxtid(false);
    // bit 11 is reserved

    leaf.set_fma(true);
    leaf.set_cmpxchg16b(true);
    // bit 14 is reserved
    leaf.set_pdcm(false);

    //bit 16 is reserved
    leaf.set_pcid(false);
    leaf.set_dca(false);
    leaf.set_sse41(true);

    leaf.set_sse42(true);
    leaf.set_x2apic(false);
    leaf.set_movbe(true);
    leaf.set_popcnt(true);

    leaf.set_tsc_deadline(false);
    leaf.set_aesni(true);
    leaf.set_xsave(true);
    leaf.set_oxsave(false); // Managed dynamically in practice

    leaf.set_avx(true);
    leaf.set_f16c(true);
    leaf.set_rdrand(true);
    // This CPUID profile will be presented to hypervisor guests
    leaf.set_hypervisor(true);

    // Set up EDX
    leaf.set_fpu(true);
    leaf.set_vme(true);
    leaf.set_de(true);
    leaf.set_pse(true);

    leaf.set_tsc(true);
    leaf.set_msr(true);
    leaf.set_pae(true);
    leaf.set_mce(true);

    leaf.set_cmpxchg8b(true);
    leaf.set_apic(true);
    // bit 10 is reserved
    leaf.set_sysenter_sysexit(true);

    leaf.set_mtrr(true);
    leaf.set_pge(true);
    leaf.set_mca(true);
    leaf.set_cmov(true);

    leaf.set_pat(true);
    leaf.set_pse36(true);
    // bit 18 is reserved
    leaf.set_clflush(true);

    // bit 20 is reserved
    // bit 21 is reserved
    // bit 22 is reserved
    leaf.set_mmx(true);

    leaf.set_fxsave_fxstor(true);
    leaf.set_sse(true);
    leaf.set_sse2(true);
    // bit 27 is reserved

    // managed dynamically in practice
    leaf.set_htt(false);
    // bits 29-31 are not used here.

    cpuid.set_feature_info(Some(leaf)).expect("can set leaf 1");

    // Leaf 2, 3, 4: all skipped on AMD

    // Leaf 5: Monitor and MWait. All zero here.
    cpuid
        .set_monitor_mwait_info(Some(MonitorMwaitInfo::empty()))
        .expect("can set leaf 5");

    // Leaf 6: Power management and some feature bits.
    //
    // Power management is all zeroed.
    let mut leaf = ThermalPowerInfo::empty();
    leaf.set_arat(true);
    leaf.set_hw_coord_feedback(false);

    cpuid.set_thermal_power_info(Some(leaf)).expect("can set leaf 6");

    // Leaf 7: Extended features
    let mut leaf = ExtendedFeatures::new();
    leaf.set_fsgsbase(true);
    leaf.set_tsc_adjust_msr(false);
    leaf.set_sgx(false);
    leaf.set_bmi1(true);

    leaf.set_hle(false);
    leaf.set_avx2(true);
    leaf.set_fdp(false);
    leaf.set_smep(true);

    leaf.set_bmi2(true);
    leaf.set_rep_movsb_stosb(true); // Also known as "ERMS".
    leaf.set_invpcid(false);
    // Bit 11 is reserved on AMD

    // PQM (bit 12) is clear here. TODO: no nice helper to set false yet.
    // Bit 13 is reserved on AMD
    // Bit 14 is reserved on AMD
    // Bit 15 is reserved on AMD

    leaf.set_avx512f(false);
    leaf.set_avx512dq(false);
    leaf.set_rdseed(true);
    leaf.set_adx(true);

    leaf.set_smap(true);
    leaf.set_avx512_ifma(false);
    // Bit 22 is reserved on AMD
    leaf.set_clflushopt(true);

    leaf.set_clwb(true);
    // Bit 25 is reserved on AMD
    // Bit 26 is reserved on AMD
    // Bit 27 is reserved on AMD

    leaf.set_avx512cd(false);
    leaf.set_sha(true);
    leaf.set_avx512bw(false);
    leaf.set_avx512vl(false);

    // Set up leaf 7 ECX

    // Bit 0 is reserved on AMD
    leaf.set_avx512vbmi(false);
    leaf.set_umip(false);
    leaf.set_pku(false);

    leaf.set_ospke(false);
    // Bit 5 is reserved on AMD
    leaf.set_avx512vbmi2(false);
    leaf.set_cet_ss(false);

    leaf.set_gfni(false); // Not in Milan
    leaf.set_vaes(true);
    leaf.set_vpclmulqdq(true);
    leaf.set_avx512vnni(false);

    leaf.set_avx512bitalg(false);
    // Bit 13 is reserved on AMD
    leaf.set_avx512vpopcntdq(false);
    // Bit 15 is reserved on AMD

    // Bits 16 through 31 are either reserved or zero on Milan.

    // Set up leaf 7 EDX
    leaf.set_fsrm(true);
    cpuid.set_extended_feature_info(Some(leaf)).expect("can set leaf 7");

    // Hide extended topology info (leaf Bh)
    cpuid.set_extended_topology_info(None).expect("can set leaf B");

    // TODO: kind of gross to have to pass an empty `CpuIdDump` here...
    let mut state = ExtendedStateInfo::empty(CpuIdDump::new());
    state.set_xcr0_supports_legacy_x87(true);
    state.set_xcr0_supports_sse_128(true);
    state.set_xcr0_supports_avx_256(true);
    // Managed dynamically in practice.
    state.set_xsave_area_size_enabled_features(0x340);
    state.set_xsave_area_size_supported_features(0x340);

    state.set_xsaveopt(true);
    state.set_xsavec(true);
    state.set_xgetbv(true);
    state.set_xsave_size(0x340);

    let mut leaves = state.into_leaves().to_vec();
    let mut ymm_state = ExtendedState::empty();
    ymm_state.set_size(0x100);
    ymm_state.set_offset(0x240);
    leaves.push(Some(ymm_state.into_leaf()));

    cpuid.set_extended_state_info(Some(&leaves[..])).expect("can set leaf Dh");

    let mut leaf = ExtendedProcessorFeatureIdentifiers::empty(Vendor::Amd);
    // This is the same as the leaf 1 EAX configured earlier.
    leaf.set_extended_signature(0x00A00F11);

    // Set up EBX
    leaf.set_pkg_type(0x4);

    // Set up ECX
    leaf.set_lahf_sahf(true);
    leaf.set_cmp_legacy(false);
    leaf.set_svm(false);
    leaf.set_ext_apic_space(false);

    leaf.set_alt_mov_cr8(true);
    leaf.set_lzcnt(true);
    leaf.set_sse4a(true);
    leaf.set_misaligned_sse_mode(true);

    leaf.set_prefetchw(true);
    // May be set in hardware, hopefully can hide hardware errata from guests
    leaf.set_osvw(false);
    leaf.set_ibs(false);
    leaf.set_xop(false);

    leaf.set_skinit(false);
    leaf.set_wdt(false);
    // Bit 15 is reserved here.
    leaf.set_lwp(false);

    leaf.set_fma4(false); // Not on Milan

    // Bits 17-19 are reserved

    // Bit 20 is reserved
    // Bit 21 is reserved, formerly TBM
    leaf.set_topology_extensions(true);
    leaf.set_perf_cntr_extensions(true);

    leaf.set_nb_perf_cntr_extensions(false);
    // Bit 25 is reserved
    leaf.set_data_access_bkpt_extension(true);
    leaf.set_perf_tsc(false);

    leaf.set_perf_cntr_llc_extensions(false);
    leaf.set_monitorx_mwaitx(false);
    leaf.set_addr_mask_extension(true);
    // Bit 31 is reserved

    // Set up EDX
    leaf.set_syscall_sysret(true);
    leaf.set_execute_disable(true);
    leaf.set_mmx_extensions(true);
    // illumos does not support setting EFER.FFSXR, so hide the bit
    leaf.set_fast_fxsave_fxstor(false);
    leaf.set_1gib_pages(true);
    leaf.set_rdtscp(true);
    leaf.set_64bit_mode(true);

    cpuid
        .set_extended_processor_and_feature_identifiers(Some(leaf))
        .expect("can set leaf 8000_0001h");

    // Leaves 8000_0002 through 8000_0005
    cpuid
        .set_processor_brand_string(Some(b"AMD EPYC 7003-like Processor"))
        .expect("can set vCPU brand string");

    // Hide L1 cache+TLB info (leaf 8000_0005h)
    cpuid.set_l1_cache_and_tlb_info(None).expect("can set leaf 8000_0005h");

    // Hide L2 and L3 cache+TLB info (leaf 8000_0006h)
    cpuid.set_l2_l3_cache_and_tlb_info(None).expect("can set leaf 8000_0006h");

    // Set up advanced power management info (leaf 8000_0007h)
    let mut leaf = ApmInfo::empty();
    leaf.set_invariant_tsc(true);
    cpuid
        .set_advanced_power_mgmt_info(Some(leaf))
        .expect("can set leaf 8000_0007h");

    // Set up processor capacity info (leaf 8000_0008h)
    let mut leaf = ProcessorCapacityAndFeatureInfo::empty();

    // Set up leaf 8000_0008 EAX
    leaf.set_physical_address_bits(0x30);
    leaf.set_linear_address_bits(0x30);
    leaf.set_guest_physical_address_bits(0);

    // St up leaf 8000_0008 EBX
    leaf.set_cl_zero(true);
    leaf.set_restore_fp_error_ptrs(true);
    leaf.set_wbnoinvd(true);

    // Populated dynamically in practice.
    leaf.set_num_phys_threads(1);
    leaf.set_apic_id_size(0);
    leaf.set_perf_tsc_size(0);

    leaf.set_invlpgb_max_pages(0);
    leaf.set_max_rdpru_id(0);

    cpuid
        .set_processor_capacity_feature_info(Some(leaf))
        .expect("can set leaf 8000_0008h");

    // Leaf 8000_000Ah is zeroed out for guests.
    cpuid
        .set_svm_info(Some(SvmFeatures::empty()))
        .expect("can set leaf 8000_000Ah");

    // Hide TLB information for 1GiB pages (leaf 8000_0019h)
    cpuid.set_tlb_1gb_page_info(None).expect("can set leaf 8000_0019h");

    // Set up processor optimization info (leaf 8000_001Ah)
    let mut leaf = PerformanceOptimizationInfo::empty();
    leaf.set_movu(true);
    leaf.set_fp256(true);
    cpuid
        .set_performance_optimization_info(Some(leaf))
        .expect("can set leaf 8000_001Ah");

    // Leaf 8000_001B and 8000_001C are handled after all other leaves.

    // Hide extended cache topology as well (Leaf 8000_001D)
    cpuid.set_extended_cache_parameters(None).expect("can set leaf 8000_001Dh");

    let mut leaf = ProcessorTopologyInfo::empty();
    // This is managed dynamically, where a single vCPU instance will see this
    // set to 1 instead.
    leaf.set_threads_per_core(2);
    cpuid
        .set_processor_topology_info(Some(leaf))
        .expect("can set leaf 8000_001Eh");

    cpuid.set_memory_encryption_info(None).expect("can set leaf 8000_001Fh");

    let mut leaf = ExtendedFeatureIdentification2::empty();
    leaf.set_no_nested_data_bp(true);
    leaf.set_lfence_always_serializing(true);
    leaf.set_null_select_clears_base(true);
    cpuid
        .set_extended_feature_identification_2(Some(leaf))
        .expect("can set leaf 8000_0021h");

    let mut dump = cpuid.into_source();

    // There are a few leaves that are not yet defined in `raw-cpuid` but we
    // commit to being zero. In practice, *omitted* leaves with an explicit
    // CPUID specification will be zero, but setting them to zero here avoids
    // all doubt.

    // First, instruction-based sampling (IBS) is hidden from guests for now
    // (note `set_ibs(false)` above)
    dump.set_leaf(0x8000_001B, Some(CpuIdResult::empty()));
    // Lightweight profiling (LWP) is not supported by Milan, and not advertised
    // to guests.  (note `set_lwp(false)` above)
    dump.set_leaf(0x8000_001C, Some(CpuIdResult::empty()));
    // SEV is not supported in guests (note `set_sev(false)` above)
    dump.set_leaf(0x8000_001F, Some(CpuIdResult::empty()));

    dump
}

pub fn turin_v1() -> CpuIdDump {
    // For VMs, a Turin-like CPU is very much like Milan with AVX-512 features,
    // so start from Milan.
    let baseline = milan_ideal();

    let mut cpuid = CpuId::with_cpuid_reader(baseline);

    let mut leaf =
        cpuid.get_feature_info().expect("baseline Milan defines leaf 1");

    // Set up EAX: Family 1Ah model 2h stepping 1.
    //
    // This corresponds to processor revision C1, the production stepping of Turin processors.
    leaf.set_extended_family_id(0x0B);
    leaf.set_base_family_id(0x0F);
    leaf.set_base_model_id(0x02);
    leaf.set_stepping_id(0x01);

    // EBX, ECX, EDX are all unchanged from Milan (same cache line flush size,
    // leaf 1 features are unchanged)

    cpuid.set_feature_info(Some(leaf)).expect("can set leaf 1");

    let mut leaf = cpuid
        .get_extended_feature_info()
        .expect("baseline Milan defines leaf 7");

    // Same as with initial Milan profiles, `rdseed` is not supported by the
    // virt stack, so we should hide it from guests for now.
    leaf.set_rdseed(false);

    // Turin supports the TSC_ADJUST MSR but guest plumbing is not present for
    // it and it's not clear what a guest would productively do with it anyway.
    leaf.set_tsc_adjust_msr(false);

    // Turin supports MOVDIR64B and MOVDIRI, so pass them through.
    leaf.set_movdir64b(true);
    leaf.set_movdiri(true);

    // These AVX512 features are present for all Turin processors.
    leaf.set_avx512f(true);
    leaf.set_avx512dq(true);
    leaf.set_avx512_ifma(true);
    leaf.set_avx512cd(true);
    leaf.set_avx512bw(true);
    leaf.set_avx512vl(true);

    leaf.set_avx512vbmi(true);
    leaf.set_avx512vbmi2(true);
    leaf.set_gfni(true);
    leaf.set_avx512vnni(true);
    leaf.set_avx512bitalg(true);
    leaf.set_avx512vpopcntdq(true);
    // While hardware supports 57-bit virtual addresses, the bhyve support is
    // not there yet.
    leaf.set_la57(false);

    leaf.set_avx512_vp2intersect(true);

    leaf.set_avx512_bf16(true);
    leaf.set_avx_vnni(true);

    cpuid.set_extended_feature_info(Some(leaf)).expect("can set leaf 7h");

    // This is the same information for leaf D as in Milan, but with the new
    // AVX-512 bits in Turin.
    // TODO: kind of gross to have to pass an empty `CpuIdDump` here...
    let mut state = ExtendedStateInfo::empty(CpuIdDump::new());
    state.set_xcr0_supports_legacy_x87(true);
    state.set_xcr0_supports_sse_128(true);
    state.set_xcr0_supports_avx_256(true);
    // Update leaf D for the larger XCR0 set
    state.set_xcr0_supports_avx512_opmask(true);
    state.set_xcr0_supports_avx512_zmm_hi256(true);
    state.set_xcr0_supports_avx512_zmm_hi16(true);
    // Managed dynamically in practice.
    state.set_xsave_area_size_enabled_features(0x980);
    // `Core::X86::Cpuid::ProcExtStateEnumEcx00`, but minus the MPK support we
    // don't make available to guests.
    state.set_xsave_area_size_supported_features(0x980);

    state.set_xsaveopt(true);
    state.set_xsavec(true);
    state.set_xgetbv(true);
    state.set_xsave_size(0x980);

    let mut leaves = state.into_leaves().to_vec();
    let mut ymm_state = ExtendedState::empty();
    ymm_state.set_size(0x100);
    ymm_state.set_offset(0x240);
    leaves.push(Some(ymm_state.into_leaf()));
    // level 3
    leaves.push(None);
    // level 4
    leaves.push(None);
    // levels 5, 6, and 7 are described in the PPR:
    // `Core::X86::Cpuid::ProcExtStateEnumEax06`
    //
    // level 5
    let mut kregs_state = ExtendedState::empty();
    kregs_state.set_size(0x040);
    kregs_state.set_offset(0x340);
    leaves.push(Some(kregs_state.into_leaf()));
    // level 6
    let mut zmmhi_state = ExtendedState::empty();
    zmmhi_state.set_size(0x200);
    zmmhi_state.set_offset(0x380);
    leaves.push(Some(zmmhi_state.into_leaf()));
    // level 7
    let mut zmmhi16_state = ExtendedState::empty();
    zmmhi16_state.set_size(0x400);
    zmmhi16_state.set_offset(0x580);
    leaves.push(Some(zmmhi16_state.into_leaf()));

    cpuid.set_extended_state_info(Some(&leaves[..])).expect("can set leaf Dh");

    let mut leaf = cpuid
        .get_extended_processor_and_feature_identifiers()
        .expect("baseline Milan defines leaf 8000_0001");

    // This is the same as the leaf 1 EAX configured earlier.
    leaf.set_extended_signature(0x00B00F21);

    // Hide topology extensions. We'd want to set this and set
    // ThreadsPerComputeUnit to indicate SMT is active, but we'd run afoul of
    // https://github.com/oxidecomputer/propolis/issues/940, which in turn
    // really needs us to disallow VM shapes with odd vCPU counts. For now, just
    // hide topology extensions and we'll get sockets into shape in a later CPU
    // platform rev.
    leaf.set_topology_extensions(false);
    // This is just strange. bhyve supports all six performance counters, so we
    // *should* be free to set this bit. Linux is fine with this. But
    // experimentally I've seen that with this bit set and TopologyExtensions
    // *not* set (and leaves 8000_001D,8000_001E zeroed), Windows Server 2022
    // gets into an infinite loop somewhere early in boot.
    //
    // We want to hide topology extensions for a bit still - we'd like to
    // indicate SMT there, but that wants some other changes (see above or
    // Propolis#940)
    //
    // So, if we don't have TopologyExtensions, apparently Windows can't have
    // six perf counters?
    leaf.set_perf_cntr_extensions(false);
    // RDTSCP requires some bhyve and Propolis work to support, so it is masked
    // off for now.
    leaf.set_rdtscp(false);
    cpuid
        .set_extended_processor_and_feature_identifiers(Some(leaf))
        .expect("can set leaf 8000_0001h");

    cpuid
        .set_processor_brand_string(Some(b"Oxide Virtual Turin-like Processor"))
        .expect("can set vCPU brand string");

    let mut leaf = cpuid
        .get_processor_capacity_feature_info()
        .expect("can get leaf 8000_0008h");

    // Support for `wbnoinvd` is hidden in bhyve for the time being. This would
    // probably be fine to pass through, but it is as-yet untested. Continue
    // hiding this instruction.
    leaf.set_wbnoinvd(false);

    // "Processor is not vulnerable to Branch Type Confusion"
    // This is 1 for all Turin processors and does not require particular MSR
    // settings or hypervisor support, so pass it along.
    leaf.set_btc_no(true);

    // BSFD, SSBD, STIBP, and IBRS, are all supported on Turin, but guests
    // are not yet allowed to access SPEC_CTRL to enable (or confirm they are
    // enabled).
    leaf.set_psfd(false);
    leaf.set_ssbd(false);
    leaf.set_stibp(false);
    leaf.set_ibrs(false);

    cpuid
        .set_processor_capacity_feature_info(Some(leaf))
        .expect("can set leaf 8000_0008h");

    let mut leaf = cpuid
        .get_performance_optimization_info()
        .expect("baseline Milan defines 8000_001Ah");
    leaf.set_fp256(false);
    leaf.set_fp512(true);
    cpuid
        .set_performance_optimization_info(Some(leaf))
        .expect("can set leaf 8000_001Ah");

    let mut leaf = cpuid
        .get_extended_feature_identification_2()
        .expect("can get leaf 8000_0021h");

    // We don't support access to MSR `BP_CFG`, so SRSO_MSR_FIX stays hidden.
    leaf.set_srso_msr_fix(false);
    // SRSO_USER_KERNEL_NO is advice about vulnerabilities the processor is not
    // affected by; no bhyve/Propolis support needed.
    leaf.set_srso_user_kernel_no(true);
    // SRSO_NO, more generally, is clear on Turin.
    leaf.set_srso_no(false);
    // IBPB_BRTYPE and SBPB are hidden because PRED_CMD and SPEC_CTRL generally
    // aren't guest-accessible yet.
    leaf.set_ibpb_brtype(false);
    leaf.set_sbpb(false);
    // Enhanced return address predictor security is another "this is just how
    // the processor behaves" bit.
    leaf.set_eraps(true);
    leaf.set_prefetchi(true);
    // FP512 downgrade is configurable via MSR, but the MSR is not made
    // available to guests. The other bits are present on all Turin processors.
    leaf.set_fp512_downgrade(false);
    leaf.set_fast_rep_scasb(true);
    leaf.set_epsf(true);
    leaf.set_opcode_0f_017_reclaim(true);
    leaf.set_amd_ermsb(true);
    leaf.set_fast_short_repe_cmpsb(true);
    leaf.set_fast_short_rep_stosb(true);
    // The EFER write is permitted in bhyve, so this *should* work? But I'm not
    // very familiar with ohw this is used in practice or where guest OSes would
    // find it beneficial. Hide it for now and we'll come back to this for a
    // broader speculative controls enablement with SPEC_CTRL/PRED_CMD later.
    leaf.set_automatic_ibrs(false);
    // The EFER write is permitted in bhyve, so this *should* work? But the
    // forward utility of this bit is not as clear, so hide it.
    leaf.set_upper_address_ignore(false);
    // Architectural behavior, so we should pass this through.
    leaf.set_fs_gs_base_write_not_serializing(true);

    cpuid
        .set_extended_feature_identification_2(Some(leaf))
        .expect("can set leaf 8000_0021h");

    // Cache topology leaves are otherwise left zeroed; if we can avoid getting
    // into it, let's try!

    let mut source = cpuid.into_source();
    // We've cleared `topology_extensions` above, now remove the leaves so
    // Propolis doesn't try specializing these; we don't want them presented yet!
    source.set_leaf(0x8000_001D, None);
    source.set_leaf(0x8000_001E, None);
    source
}

pub fn turin_v2(vcpu_count: u16) -> Result<CpuIdDump, CpuPlatformError> {
    // Turin V2 is a result of discovering that some guest software does depend
    // on cache size information in AMD CPUID leaf 8000_0006. See
    // https://github.com/oxidecomputer/propolis/issues/1152 for at least one
    // known case.
    //
    // We want to minimize the amount these reported values differ from the
    // actual hardware a guest is placed on. We *must not* try to populate this
    // based on an actual sled selection: this would either limit migration to
    // same-or-better caches *or* make migration liable to having CPUID lie
    // w.r.t actual hardware. Instead, we'll assume that future caches are at
    // least "as good as" Turin - thankfully Turin and Turin Dense have the same
    // L1/L2 shapes. Then we can just use Turin's L1 and L2 shapes here, accept
    // that Turin VMs will be too pessimistic about caches on future hardware,
    // and ... we only have the problem of describing L3 left.
    //
    // How do we describe L3? The amount of L3 "actually" available to a guest
    // is just the whole unified L3 of the physical processor. On actual Turin
    // hardware to date that is 32 MiB of L3 per CCD, times the number of dies
    // in the package. This is just in contention with everyone else's use (or
    // not!) of L3. And the number of CPUs does not predict the number of CCDs -
    // Turin Dense, for example, has twice as many CPUs and threads per CCD!
    //
    // Since, as seen so far, guest software uses L3 size to tune when to choose
    // non-temporal accesses so as to not churn cache, we can *kind of* reflect
    // that into guests by sizing the reported L3 as a function of the vCPU
    // count. A VM encompassing a whole 256-thread sled would be told it has the
    // whole L3 to work with, whereas a sled full of 2-vCPU VMs would "fail
    // safe" in that if all VMs were in memcpy() they would decide the copy is
    // churning cache if each were churning their ~1/128th slice of the
    // universe.
    //
    // This is still only a proxy for the pessimal case, because it's plenty
    // possible for VMs to be stepping on each others' cache lines all day. A
    // true partitioning mechanism would use L3 QoS, which we may do in the
    // future! That mitigates noisy neighbors, but doesn't help us size L3
    // correctly given different CPU-per-CCD parts, and further variance on
    // future hardware.
    //
    // For the sake of doing *something*, we go with a more common form of
    // Turin: assume 8 cores/16 threads per CCD, that each CCD has 32 MiB of
    // memory, and that we can size a VM's "L3" as "32M / 16 * vCPUs". This
    // under-reports available L3 for parts with more vCPU-per-L3 ("high cache"
    // and some higher-frequency SKUs), and over-reports available L3 on parts
    // with more vCPU-per-L3 (particularly Turin Dense).
    //
    // The above hopefully informs you, dear reader, about why we'd really
    // rather not populate this leaf in the general case. glibc considered the
    // misbehavior that has us here to be a bug, which was fixed in glibc 2.39
    // and backported to 2.38 as well as 2.37. This was *not* backported to
    // 2.35, which is in Ubuntu 22.04, which has LTS extending another year or
    // so. So while this is a (fixed!) guest software bug, we'll not try being
    // clever about 8000_0006 for a while longer.
    //
    // PS: this can be a counter-optimization for some guest workloads,
    // particularly when there is no leaf 8000_001D subleaf 3. See Turin V3.
    let mut cpuid = CpuId::with_cpuid_reader(turin_v1());

    // Set up L1 cache+TLB info (leaf 8000_0005h)
    let mut leaf = L1CacheTlbInfo::empty();

    leaf.set_itlb_2m_4m_size(0x40);
    leaf.set_itlb_2m_4m_associativity(0xff);
    leaf.set_dtlb_2m_4m_size(0x60);
    leaf.set_dtlb_2m_4m_associativity(0xff);

    leaf.set_itlb_4k_size(0x40);
    leaf.set_itlb_4k_associativity(0xff);
    leaf.set_dtlb_4k_size(0x60);
    leaf.set_dtlb_4k_associativity(0xff);

    leaf.set_dcache_line_size(CACHE_LINE_SIZE);
    leaf.set_dcache_lines_per_tag(0x01);
    leaf.set_dcache_associativity(0x0c);
    leaf.set_dcache_size(0x30);

    leaf.set_icache_line_size(CACHE_LINE_SIZE);
    leaf.set_icache_lines_per_tag(0x01);
    leaf.set_icache_associativity(0x08);
    leaf.set_icache_size(0x20);

    cpuid
        .set_l1_cache_and_tlb_info(Some(leaf))
        .expect("can set leaf 8000_0005h");

    // Set up L2 and L3 cache+TLB info (leaf 8000_0006h)
    //
    // Note that associativity values here are encoded according to APM table
    // > L2/L3 Cache and TLB Associativity Field Encoding
    let mut leaf = L2And3CacheTlbInfo::empty();

    // Set up leaf 8000_0006h EAX
    //
    // The "smaller" sizes are because between Milan and Turin these values were
    // changed to be encoded as a multiple of 32. As of AMD APM 3.39
    // (2026-10-28), the "multiply-by-32" behavior is indicated by the
    // L2TlbSizeX32 bit but that bit was omitted in the Turin V2 CPU platform.
    // The L2 TLB is described as having 2048 entries, so (with apologies to
    // guests), Turin V2 VMs would have to "simply know" to scale by 32.
    //
    // L2TlbSizeX32 is set in TurinV3.
    leaf.set_itlb_2m_4m_size(0x040);
    leaf.set_itlb_2m_4m_associativity(0x2);
    leaf.set_dtlb_2m_4m_size(0x080);
    leaf.set_dtlb_2m_4m_associativity(0x4);

    // Set up leaf 8000_0006h EBX
    //
    // On Zen 5, L2 4k TLB sizes are scaled in the same way as for 2m/4m above.
    leaf.set_itlb_4k_size(0x040);
    leaf.set_itlb_4k_associativity(0x4);
    leaf.set_dtlb_4k_size(0x080);
    leaf.set_dtlb_4k_associativity(0x6);

    // Set up leaf 8000_0006h ECX
    //
    // This generally the same shape as Milan, but larger.
    leaf.set_l2cache_line_size(CACHE_LINE_SIZE);
    leaf.set_l2cache_lines_per_tag(0x1);
    // 8-way associative (encoded as "8 to 15-way"). This was retained from
    // Milan in error, and should have been "8", encoding "16-way" to reflect
    // the 1MiB L2 cache.
    leaf.set_l2cache_associativity(0x6);
    leaf.set_l2cache_size(0x0400);

    // Set up leaf 8000_0006h EDX
    //
    // L3 size is the trickier one. The big comment at the top of this
    // function talks about this math.

    // There are less than 2**21 vCPUs.
    let vm_l3_share_kb = L3_KB_PER_VCPU * u32::from(vcpu_count);
    // L3 is recorded in units of 512KiB. L3_KB_PER_VCPU is 2048 (for 2MiB), so
    // this will divide evenly (not round down!) for all vCPU counts.
    let leaf_edx_l3_size_scaled = vm_l3_share_kb / 512;
    // This field in edx is 14 bits, so check the computed value fits. This is
    // effectively a limit of 4096 vCPUs.
    if leaf_edx_l3_size_scaled >= (1 << 14) {
        return Err(CpuPlatformError::OutOfRange {
            leaf: 0x8000_0006,
            field: "L3 cache size",
            param: "ncpu",
        });
    }
    leaf.set_l3cache_size(leaf_edx_l3_size_scaled);
    leaf.set_l3cache_line_size(CACHE_LINE_SIZE);
    leaf.set_l3cache_lines_per_tag(0x1);
    // "9" means "Value for all fields should be determined from Fn8000_001D". A
    // Turin V2 did not have a leaf 8000_001D, so arguably this should have been
    // "8", to encode "16 to 31-way". Turin V3 adds leaf 8000_001D, making this
    // acceptable later on.
    leaf.set_l3cache_associativity(0x9);

    cpuid
        .set_l2_l3_cache_and_tlb_info(Some(leaf))
        .expect("can set leaf 8000_0006h");

    Ok(cpuid.into_source())
}

pub fn turin_v3(vcpu_count: u16) -> Result<CpuIdDump, CpuPlatformError> {
    // Like Turin V2 before it, Turin V3 includes fixes around cache information
    // from discoveries that guest software reads CPUID in unanticipated ways.
    // This time, see https://github.com/oxidecomputer/propolis/issues/1258 for
    // some background.
    //
    // There were typos in both L2 and L3 cache associativity, in the earlier
    // Turin V2 leaf 8000_0006h. L2 cache associativity is fixed here, and the
    // earlier Turin V2 description of L3 cache associativity becomes more
    // correct here by adding leaf 8000_001D.
    //
    // Leaf 8000_001Dh and 8000_001Eh are both indicated as valid by
    // 8000_0001_ECX[TopologyExtensions]. Since neither of these *should* be
    // read, to our knowledge guest software only reads 8000_001Dh incorrectly,
    // and all bits in 8000_001Eh would come from Propolis, we'll only fill in
    // 8000_001D here, and leave 8000_001Eh all zeroes.
    //
    // The actual cache layout differs from, but is related to, the values in
    // 8000_0006. Leaf 8000_001D describes L3 in terms of individual L3 caches
    // as visible from a core, which is to say the 32MiB construction shared
    // across 16 vCPUs (on non-Dense Turin). We size 8000_001D in line with
    // this, where with fewer than one L3 worth of vCPUs, the reported L3 is
    // smaller in both leaves. When there are greater than one L3 worth of
    // vCPUs, the remaining `vcpu_count % 16` vCPUs see they share a 32 MiB L3
    // of their own.
    //
    // This strictly-speaking overstates cache, compared to Turin V2, and admits
    // the possibility that the total of guests on a sled could see more L3 than
    // actually present in hardware[1]. It also implies particular L3 sharing
    // relationships which may not be upheld in practice.
    //
    // For some workloads, it is important that 8000_001D does not overstate the
    // size of L3 available to a thread. When the leaf is available, it is used
    // in heuristics (such as glibc) to pick a threshold to switch to
    // non-temporal bulk memory operations. Larger-than-hardware 8000_001D
    // values can result in excessive L3 churn, and generally degraded
    // performance for any cores sharing the L3.
    //
    // Finally, the "2MiB of L3 per core" assumption is wrong today for Dense
    // Turin, and "32MiB of L3 per CCD" will be wrong in the future with Venice.
    // This will need to be moved to configuration for more representative CPU
    // platforms as the need arises.
    //
    // [1]: Imagine a CPU with 6 CCDs each having a 32 MiB L3 cache, and four
    //      20-core VMs. Each VM would have "16-processor-shared" L3s of 32MiB.
    //      The first L3 in each VM would be 16-processor-shared, but the second
    //      would only be shared across four processors. In total, the four VMs
    //      would see eight 32 MiB L3s while the hardware they're on has six.
    //      This is still probably "less weird" than CPUs having a different
    //      size of L3, since guest software seems to generally not consider
    //      that possibility at all.
    //
    //      An alternative would be to divide cores across CCDs evenly. 22-core
    //      VMs (and many others) don't divide evenly, so some L3s would have 5
    //      cores and some would have 6, with attendant varying sizes.
    let mut cpuid = CpuId::with_cpuid_reader(turin_v2(vcpu_count)?);

    // In addition to the cache sadness above, Turin V3 excitingly enables
    // x2APIC! This is actually the top-line point for most guest uses.
    let mut feature_info = cpuid.get_feature_info().expect("can get leaf 1");
    feature_info.set_x2apic(true);
    cpuid.set_feature_info(Some(feature_info)).expect("can set leaf 1");

    // Send an all-zero leaf B. Propolis fills in all bits of these leaves based
    // on the CPU topology and instance spec, but we send a zeroed leaf to opt
    // into specialization.
    let thread_desc = ExtendedTopologyLevel::empty();
    let core_desc = ExtendedTopologyLevel::empty();
    let levels = &[thread_desc, core_desc];
    cpuid.set_extended_topology_info(Some(levels)).expect("can set leaf B");

    let mut l2_l3_info = cpuid
        .get_l2_l3_cache_and_tlb_info()
        .expect("turin_v2 has leaf 8000_0006h");
    // "8", encoding "16 to 31-way". As noted in `turin_v2`, the previous value
    // of "6" was an incorrect holdover from the 512KiB L2 caches of Milan.
    l2_l3_info.set_l2cache_associativity(8);
    cpuid
        .set_l2_l3_cache_and_tlb_info(Some(l2_l3_info))
        .expect("can set leaf 8000_0006h");

    let mut ext_features_2 = cpuid
        .get_extended_feature_identification_2()
        .expect("can get leaf 8000_0021h");
    // This should have been set in Turin V2 with the other 8000_0006 bits, but
    // was overlooked at the time.
    ext_features_2.set_l2_tlb_size_x32(true);
    cpuid
        .set_extended_feature_identification_2(Some(ext_features_2))
        .expect("can set leaf 8000_0021h");

    //
    // Set up extended cache hierarchy info (leaf 8000_001Dh)
    //

    // The following enums and builders are as defined in the APM under
    // > Function 8000_001Dh—Cache Topology Information
    //
    // These would probably all be better-placed as setters and encoding rules
    // on `CacheParameters` in `rust-cpuid`.
    //
    // Note that for fields that record "N-1" like `NumSharingCache`, the
    // structs take "N" and subtract 1 when encoding to a u32.

    enum CacheLevel {
        L1 = 0b001,
        L2 = 0b010,
        L3 = 0b011,
    }

    #[expect(dead_code, reason = "included for completeness")]
    enum CacheType {
        Null = 0x00,
        Data = 0x01,
        Instruction = 0x02,
        Unified = 0x03,
    }

    struct CachePropertiesEax {
        num_sharing_cache: u16,
        fully_associative: bool,
        self_initialization: bool,
        cache_level: CacheLevel,
        cache_type: CacheType,
    }

    impl CachePropertiesEax {
        fn encode(self) -> u32 {
            (self.cache_type as u32)
                | (self.cache_level as u32) << 5
                | u32::from(self.self_initialization) << 8
                | u32::from(self.fully_associative) << 9
                | (u32::from(self.num_sharing_cache) - 1) << 14
        }
    }

    struct CachePropertiesEbx {
        cache_num_ways: u16,
        cache_phys_partitions: u16,
        cache_line_size: u16,
    }

    impl CachePropertiesEbx {
        fn encode(self) -> u32 {
            (u32::from(self.cache_line_size) - 1)
                | (u32::from(self.cache_phys_partitions) - 1) << 12
                | (u32::from(self.cache_num_ways) - 1) << 22
        }
    }

    struct CachePropertiesEcx {
        cache_num_sets: u32,
    }

    impl CachePropertiesEcx {
        fn encode(self) -> u32 {
            self.cache_num_sets - 1
        }
    }

    struct CachePropertiesEdx {
        wbinvd: bool,
        cache_inclusive: bool,
    }

    impl CachePropertiesEdx {
        fn encode(self) -> u32 {
            u32::from(self.wbinvd) | u32::from(self.cache_inclusive) << 1
        }
    }

    let cache_line_size: u16 =
        CACHE_LINE_SIZE.try_into().expect("0x40 fits in u16");

    // This value indicates the field is a placeholder, where the value chosen
    // here will be specialized by Propolis to a VM-specific value in accordance
    // with the CpuTopology for that VM's InstanceSpec.
    //
    // This could be 0xABCD or any other obviously-bogus value, but similar
    // one-off placeholders in previous CPU platforms happen to also be 1.
    const CACHE_SHARING_PLACEHOLDER: u16 = 1;

    let l1d_desc = CpuIdResult {
        eax: CachePropertiesEax {
            num_sharing_cache: CACHE_SHARING_PLACEHOLDER,
            fully_associative: false,
            self_initialization: true,
            cache_level: CacheLevel::L1,
            cache_type: CacheType::Data,
        }
        .encode(),
        ebx: CachePropertiesEbx {
            // Must be consistent with `set_dcache_associativity` (inherited
            // from `turin_v2`)
            cache_num_ways: 0x0c,
            cache_phys_partitions: 1,
            // Must be consistent with `set_dcache_line_size` (inherited from
            // `turin_v2`)
            cache_line_size,
        }
        .encode(),
        ecx: CachePropertiesEcx {
            // The product of this value, `cache_num_ways`, and
            // `cache_line_size` must match `set_dcache_size` in `turin_v2`:
            // 0x40 * 0x0c * 0x40 == 0xc000 == 48KiB (aka 0x30 KiB) of L1d.
            cache_num_sets: 0x40,
        }
        .encode(),
        edx: CachePropertiesEdx { wbinvd: false, cache_inclusive: false }
            .encode(),
    };

    let l1i_desc = CpuIdResult {
        eax: CachePropertiesEax {
            num_sharing_cache: CACHE_SHARING_PLACEHOLDER,
            fully_associative: false,
            self_initialization: true,
            cache_level: CacheLevel::L1,
            cache_type: CacheType::Instruction,
        }
        .encode(),
        ebx: CachePropertiesEbx {
            // Must be consistent with `set_icache_associativity` (inherited
            // from `turin_v2`)
            cache_num_ways: 0x08,
            cache_phys_partitions: 1,
            // Must be consistent with `set_icache_line_size` (inherited from
            // `turin_v2`)
            cache_line_size,
        }
        .encode(),
        ecx: CachePropertiesEcx {
            // The product of this value, `cache_num_ways`, and
            // `cache_line_size` must match `set_icache_size` in `turin_v2`:
            // 0x40 * 0x08 * 0x40 == 0x8000 == 32KiB (aka 0x20 KiB) of L1i.
            cache_num_sets: 64,
        }
        .encode(),
        edx: CachePropertiesEdx { wbinvd: false, cache_inclusive: false }
            .encode(),
    };

    let l2_desc = CpuIdResult {
        eax: CachePropertiesEax {
            num_sharing_cache: CACHE_SHARING_PLACEHOLDER,
            fully_associative: false,
            self_initialization: true,
            cache_level: CacheLevel::L2,
            cache_type: CacheType::Unified,
        }
        .encode(),
        ebx: CachePropertiesEbx {
            // In accordance with L2 associativity as updated for Turin V3.
            cache_num_ways: 16,
            cache_phys_partitions: 1,
            // In accordance with `set_l2cache_line_size` above.
            cache_line_size,
        }
        .encode(),
        ecx: CachePropertiesEcx {
            // The product of this value, `cache_num_ways`, and
            // `cache_line_size` must match `set_l2cache_size` in `turin_v2`:
            // 0x40 * 0x10 * 0x400 == 0x100000 == 1024KiB (aka 0x400 KiB) of L2.
            cache_num_sets: 0x400,
        }
        .encode(),
        edx: CachePropertiesEdx { wbinvd: false, cache_inclusive: true }
            .encode(),
    };

    // Get ahead of computing `vm_l3_share_sets` as zero, below. One is
    // subtracted for the CPUID leaf encoding, and `0-1` would unleash havoc.
    if vcpu_count == 0 {
        return Err(CpuPlatformError::OutOfRange {
            leaf: 0x8000_001D,
            field: "CacheNumSets",
            param: "vcpu_count",
        });
    }

    // A Zen 5 L3 is 16-way associative. Leaf 8000_0006's value
    // (`set_l3cache_associativity(0x9)` in `turin_v2`) says to look here,
    // rather than us having to make the two match.
    const VM_L3_NUM_WAYS: u32 = 16;
    // Limiting by VCPU_PER_CCD is unfortunate, and not without issue, but
    // hopefully less troublesome than Turin V2. The theory comment above gets
    // into why.
    let vcpu_per_l3 = std::cmp::min(VCPU_PER_CCD, vcpu_count);
    let vm_l3_share_bytes = L3_KB_PER_VCPU * 1024 * u32::from(vcpu_per_l3);
    // This is the math in comments on cache sizes above, but backwards to work
    // out the correct `cache_num_sets` for L3.
    let vm_l3_share_sets = vm_l3_share_bytes / CACHE_LINE_SIZE / VM_L3_NUM_WAYS;

    let l3_desc = CpuIdResult {
        eax: CachePropertiesEax {
            num_sharing_cache: CACHE_SHARING_PLACEHOLDER,
            fully_associative: false,
            self_initialization: true,
            cache_level: CacheLevel::L3,
            cache_type: CacheType::Unified,
        }
        .encode(),
        ebx: CachePropertiesEbx {
            cache_num_ways: VM_L3_NUM_WAYS as u16,
            cache_phys_partitions: 1,
            // In accordance with `set_l3cache_line_size` above.
            cache_line_size,
        }
        .encode(),
        ecx: CachePropertiesEcx { cache_num_sets: vm_l3_share_sets }.encode(),
        edx: CachePropertiesEdx { wbinvd: true, cache_inclusive: false }
            .encode(),
    };

    let levels = [l1d_desc, l1i_desc, l2_desc, l3_desc];
    cpuid
        .set_extended_cache_parameters(Some(levels.as_slice()))
        .expect("can set leaf 8000_001Dh");

    let zeroed_topo_info = ProcessorTopologyInfo::empty();
    cpuid
        .set_processor_topology_info(Some(zeroed_topo_info))
        .expect("can set leaf 8000_001Eh");

    let mut leaf = cpuid
        .get_extended_processor_and_feature_identifiers()
        .expect("Turin V3 defines leaf 8000_0001");
    leaf.set_svm(true);
    cpuid.set_extended_processor_and_feature_identifiers(Some(leaf));
    let mut svm = CpuIdResult::empty();
    svm.eax = 0x0000_0001;
    svm.ebx = 0x0000_0008;
    svm.ecx = 0x0000_0000;
    svm.edx = 0x0004_2001;
    let mut dump = cpuid.into_source();
    dump.set_leaf(0x8000_000A, Some(svm));

    Ok(dump)
}

pub fn milan_rfd314() -> CpuIdDump {
    // This is the Milan we'd "want" to expose, absent any other constraints.
    let baseline = milan_ideal();

    let mut cpuid = CpuId::with_cpuid_reader(baseline);

    let mut leaf = cpuid
        .get_extended_feature_info()
        .expect("baseline Milan defines leaf 1");

    // RFD 314 describes the circumstances around RDSEED, but it is not
    // currently available.
    leaf.set_rdseed(false);

    cpuid.set_extended_feature_info(Some(leaf)).expect("can set leaf 7h");

    let mut leaf = cpuid
        .get_extended_processor_and_feature_identifiers()
        .expect("baseline Milan defines leaf 8000_0001");
    // RFD 314 describes these leaf 8000_0001 wrinkles.
    //
    // Extended APIC space support was originally provided to guests because the
    // host supports it and it was passed through. The extended space is not
    // supported in Bhyve, but we leave it set here to not change it from under
    // guests.
    //
    // Bhyve now supports all six performance counters, so we could set the perf
    // counter extension bit here, but again it is left as-is to not change
    // CPUID from under a guest.
    //
    // RDTSCP requires some Bhyve and Propolis work to support, so it is masked
    // off for now.
    leaf.set_ext_apic_space(true);
    leaf.set_perf_cntr_extensions(false);
    leaf.set_rdtscp(false);

    cpuid
        .set_extended_processor_and_feature_identifiers(Some(leaf))
        .expect("can set leaf 8000_0001h");

    // VMs on Milan currently get brand string and cache topology information
    // from the host processor, so replicate it to minimize changes for now.

    // Leaves 8000_0002 through 8000_0005
    cpuid
        .set_processor_brand_string(Some(b"AMD EPYC 7713P 64-Core Processor"))
        .expect("can set vCPU brand string");

    // Set up L1 cache+TLB info (leaf 8000_0005h)
    let mut leaf = L1CacheTlbInfo::empty();

    leaf.set_itlb_2m_4m_size(0x40);
    leaf.set_itlb_2m_4m_associativity(0xff);
    leaf.set_dtlb_2m_4m_size(0x40);
    leaf.set_dtlb_2m_4m_associativity(0xff);

    leaf.set_itlb_4k_size(0x40);
    leaf.set_itlb_4k_associativity(0xff);
    leaf.set_dtlb_4k_size(0x40);
    leaf.set_dtlb_4k_associativity(0xff);

    leaf.set_dcache_line_size(0x40);
    leaf.set_dcache_lines_per_tag(0x01);
    leaf.set_dcache_associativity(0x08);
    leaf.set_dcache_size(0x20);

    leaf.set_icache_line_size(0x40);
    leaf.set_icache_lines_per_tag(0x01);
    leaf.set_icache_associativity(0x08);
    leaf.set_icache_size(0x20);

    cpuid
        .set_l1_cache_and_tlb_info(Some(leaf))
        .expect("can set leaf 8000_0005h");

    // Set up L2 and L3 cache+TLB info (leaf 8000_0006h)
    //
    // Note that associativity values here are encoded according to APM table
    // > L2/L3 Cache and TLB Associativity Field Encoding
    let mut leaf = L2And3CacheTlbInfo::empty();

    // Set up leaf 8000_0006h EAX
    leaf.set_itlb_2m_4m_size(0x200);
    leaf.set_itlb_2m_4m_associativity(0x2);
    leaf.set_dtlb_2m_4m_size(0x800);
    leaf.set_dtlb_2m_4m_associativity(0x4);

    // Set up leaf 8000_0006h EBX
    leaf.set_itlb_4k_size(0x200);
    leaf.set_itlb_4k_associativity(0x4);
    leaf.set_dtlb_4k_size(0x800);
    leaf.set_dtlb_4k_associativity(0x6);

    // Set up leaf 8000_0006h ECX
    leaf.set_l2cache_line_size(0x40);
    leaf.set_l2cache_lines_per_tag(0x1);
    // 8-way associative (encoded as "8 to 15-way")
    leaf.set_l2cache_associativity(0x6);
    leaf.set_l2cache_size(0x0200);

    // Set up leaf 8000_0006h EDX
    leaf.set_l3cache_line_size(0x40);
    leaf.set_l3cache_lines_per_tag(0x1);
    // "9" is described in the APM to mean "see leaf 8000_001D".
    leaf.set_l3cache_associativity(0x9);
    leaf.set_l3cache_size(0x0200);

    cpuid
        .set_l2_l3_cache_and_tlb_info(Some(leaf))
        .expect("can set leaf 8000_0006h");

    let mut leaf = cpuid
        .get_processor_capacity_feature_info()
        .expect("can get leaf 8000_0008h");

    // Support for `wbnoinvd` is hidden in bhyve for the time being. This would
    // probably be fine to pass through, but it is as-yet untested. Continue
    // hiding this instruction.
    leaf.set_wbnoinvd(false);

    cpuid
        .set_processor_capacity_feature_info(Some(leaf))
        .expect("can set leaf 8000_0008h");

    // Set up TLB information for 1GiB pages (leaf 8000_0019h)
    let mut leaf = Tlb1gbPageInfo::empty();
    leaf.set_dtlb_l1_1gb_associativity(0xF);
    leaf.set_dtlb_l1_1gb_size(0x40);
    leaf.set_itlb_l1_1gb_associativity(0xF);
    leaf.set_itlb_l1_1gb_size(0x40);
    leaf.set_dtlb_l2_1gb_associativity(0xF);
    leaf.set_dtlb_l2_1gb_size(0x40);
    leaf.set_itlb_l2_1gb_associativity(0);
    leaf.set_itlb_l2_1gb_size(0);
    cpuid.set_tlb_1gb_page_info(Some(leaf)).expect("can set leaf 8000_0019h");

    // Set up extended cache hierarchy info (leaf 8000_001Dh)
    //
    // This is the fabricated cache topology from Bhyve. We could be more
    // precise, for dubious benefit. This is discussed in more detail in RFD
    // 314.
    let levels = vec![
        CpuIdResult {
            eax: 0x00000121,
            ebx: 0x0000003F,
            ecx: 0x00000000,
            edx: 0x00000000,
        },
        CpuIdResult {
            eax: 0x00000143,
            ebx: 0x0000003F,
            ecx: 0x00000000,
            edx: 0x00000000,
        },
        CpuIdResult {
            eax: 0x00000163,
            ebx: 0x0000003F,
            ecx: 0x00000000,
            edx: 0x00000000,
        },
    ];
    cpuid
        .set_extended_cache_parameters(Some(levels.as_slice()))
        .expect("can set leaf 8000_001Dh");

    cpuid.into_source()
}

pub fn dump_to_cpuid_entries(dump: CpuIdDump) -> Vec<CpuidEntry> {
    let mut entries = Vec::new();

    for (leaf, subleaf, regs) in dump.into_iter() {
        entries.push(CpuidEntry {
            leaf,
            subleaf,
            eax: regs.eax,
            ebx: regs.ebx,
            ecx: regs.ecx,
            edx: regs.edx,
        });
    }

    // Entry order does not actually matter. Sort here because it's fast (~30-35
    // leaves) and looking at the vec in logs or on the wire *so* much nicer.
    entries.sort_by(|left, right| {
        let by_leaf = left.leaf.cmp(&right.leaf);
        if by_leaf == std::cmp::Ordering::Equal {
            left.subleaf.cmp(&right.subleaf)
        } else {
            by_leaf
        }
    });

    entries
}

/// Tests for CPU platforms are morally similar to snapshot tests, in that the
/// platform should not (without very good reason) change after its initial
/// committed definition. Or at least after its definition becomes available in
/// the public API of a released Nexus.
///
/// The RFD 314 definition of Milan includes description and rationalization of
/// most bits communicated by CPUID as of its writing, and is somewhat more
/// verbose than we expect future CPU profile definitions to be. It may or may
/// not prove useful to include snapshots of future CPU platforms here and
/// validate that the bits they were initially defined as do not change even as
/// the functions to compute them in `raw-cpuid` might.
#[cfg(test)]
mod test {
    use crate::app::instance_platform::cpu_platform::{
        L3_KB_PER_CCD, L3_KB_PER_VCPU, dump_to_cpuid_entries, milan_rfd314,
        turin_v1, turin_v2, turin_v3,
    };
    use raw_cpuid::{
        CacheParametersIter, CacheType, CpuId, CpuIdDump, CpuIdReader,
        CpuIdResult, CpuIdWriter, L1CacheTlbInfo, L2And3CacheTlbInfo,
        Tlb1gbPageInfo,
    };
    use sled_agent_client::types::CpuidEntry;

    macro_rules! cpuid_leaf {
        ($leaf:literal, $eax:literal, $ebx:literal, $ecx:literal, $edx:literal) => {
            CpuidEntry {
                leaf: $leaf,
                subleaf: None,
                eax: $eax,
                ebx: $ebx,
                ecx: $ecx,
                edx: $edx,
            }
        };
    }

    macro_rules! cpuid_subleaf {
        ($leaf:literal, $sl:literal, $eax:literal, $ebx:literal, $ecx:literal, $edx:literal) => {
            CpuidEntry {
                leaf: $leaf,
                subleaf: Some($sl),
                eax: $eax,
                ebx: $ebx,
                ecx: $ecx,
                edx: $edx,
            }
        };
    }

    // This CPUID leaf blob is a collection of the leaves described in RFD 314.
    // RFD 314 is the source of truth for what bits are set here and why.
    // `milan_rfd314()` constructs what ought to be an *identical* set of bits,
    // but in a manner more amenable to machine validation that pairs of CPU
    // platforms are (or are not!) compatible, be they virtual (guest) CPUs or,
    // later, physical (host) CPUs.
    //
    // This is present only to validate initial CPU platforms work and as a link
    // between 314 and the present day. Actual guest CPU platforms may differ as
    // we enable additional guest functionality in the future; this is not a
    // source of truth for actual guest platforms.
    const MILAN_CPUID: [CpuidEntry; 29] = [
        cpuid_leaf!(0x0, 0x0000000D, 0x68747541, 0x444D4163, 0x69746E65),
        cpuid_leaf!(0x1, 0x00A00F11, 0x00000800, 0xF6D83203, 0x078BFBFF),
        cpuid_leaf!(0x5, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x6, 0x00000004, 0x00000000, 0x00000000, 0x00000000),
        cpuid_subleaf!(
            0x7, 0x0, 0x00000000, 0x219803A9, 0x00000600, 0x00000010
        ),
        cpuid_subleaf!(
            0x7, 0x1, 0x00000000, 0x00000000, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x0, 0x00000007, 0x00000340, 0x00000340, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x1, 0x00000007, 0x00000340, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x2, 0x00000100, 0x00000240, 0x00000000, 0x00000000
        ),
        cpuid_leaf!(0x80000000, 0x80000021, 0x68747541, 0x444D4163, 0x69746E65),
        cpuid_leaf!(0x80000001, 0x00A00F11, 0x40000000, 0x444001F9, 0x25D3FBFF),
        cpuid_leaf!(0x80000002, 0x20444D41, 0x43595045, 0x31373720, 0x36205033),
        cpuid_leaf!(0x80000003, 0x6F432D34, 0x50206572, 0x65636F72, 0x726F7373),
        cpuid_leaf!(0x80000004, 0x20202020, 0x20202020, 0x20202020, 0x00202020),
        cpuid_leaf!(0x80000005, 0xFF40FF40, 0xFF40FF40, 0x20080140, 0x20080140),
        cpuid_leaf!(0x80000006, 0x48002200, 0x68004200, 0x02006140, 0x08009140),
        cpuid_leaf!(0x80000007, 0x00000000, 0x00000000, 0x00000000, 0x00000100),
        cpuid_leaf!(0x80000008, 0x00003030, 0x00000005, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000000A, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x80000019, 0xF040F040, 0xF0400000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001A, 0x00000006, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001B, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001C, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_subleaf!(
            0x8000001D, 0x00, 0x00000121, 0x0000003F, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0x8000001D, 0x01, 0x00000143, 0x0000003F, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0x8000001D, 0x02, 0x00000163, 0x0000003F, 0x00000000, 0x00000000
        ),
        cpuid_leaf!(0x8000001E, 0x00000000, 0x00000100, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001F, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x80000021, 0x00000045, 0x00000000, 0x00000000, 0x00000000),
    ];

    // This CPUID leaf blob is some small tweaks on top of the "ideal Milan",
    // maintaining some details that are disabled due to needed bhyve support
    // and including Turin-specific features as supported and relevant to
    // guests.
    const TURIN_V1_CPUID: [CpuidEntry; 25] = [
        cpuid_leaf!(0x0, 0x0000000D, 0x68747541, 0x444D4163, 0x69746E65),
        cpuid_leaf!(0x1, 0x00B00F21, 0x00000800, 0xF6D83203, 0x078BFBFF),
        cpuid_leaf!(0x5, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x6, 0x00000004, 0x00000000, 0x00000000, 0x00000000),
        cpuid_subleaf!(
            0x7, 0x0, 0x00000001, 0xF1BB03A9, 0x18005F42, 0x00000110
        ),
        cpuid_subleaf!(
            0x7, 0x1, 0x00000030, 0x00000000, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x0, 0x000000E7, 0x00000980, 0x00000980, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x1, 0x00000007, 0x00000980, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x2, 0x00000100, 0x00000240, 0x00000000, 0x00000000
        ),
        /*
         * subleaves 3 and 4 are all-zero
         */
        cpuid_subleaf!(
            0xD, 0x5, 0x00000040, 0x00000340, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x6, 0x00000200, 0x00000380, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x7, 0x00000400, 0x00000580, 0x00000000, 0x00000000
        ),
        cpuid_leaf!(0x80000000, 0x80000021, 0x68747541, 0x444D4163, 0x69746E65),
        cpuid_leaf!(0x80000001, 0x00B00F21, 0x40000000, 0x440001F1, 0x25D3FBFF),
        cpuid_leaf!(0x80000002, 0x6469784F, 0x69562065, 0x61757472, 0x7554206C),
        cpuid_leaf!(0x80000003, 0x2D6E6972, 0x656B696C, 0x6F725020, 0x73736563),
        cpuid_leaf!(0x80000004, 0x2020726F, 0x20202020, 0x20202020, 0x00202020),
        cpuid_leaf!(0x80000007, 0x00000000, 0x00000000, 0x00000000, 0x00000100),
        cpuid_leaf!(0x80000008, 0x00003030, 0x20000005, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000000A, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001A, 0x0000000A, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001B, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001C, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001F, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x80000021, 0x411D8C47, 0x00000000, 0x00000000, 0x00000000),
    ];

    // The expected Turin V2 CPUID leaves given a 4-vCPU guest. Unlike earlier
    // platforms, the constructed profile is a function of VM shape.
    const TURIN_V2_CPUID: [CpuidEntry; 27] = [
        cpuid_leaf!(0x0, 0x0000000D, 0x68747541, 0x444D4163, 0x69746E65),
        cpuid_leaf!(0x1, 0x00B00F21, 0x00000800, 0xF6D83203, 0x078BFBFF),
        cpuid_leaf!(0x5, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x6, 0x00000004, 0x00000000, 0x00000000, 0x00000000),
        cpuid_subleaf!(
            0x7, 0x0, 0x00000001, 0xF1BB03A9, 0x18005F42, 0x00000110
        ),
        cpuid_subleaf!(
            0x7, 0x1, 0x00000030, 0x00000000, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x0, 0x000000E7, 0x00000980, 0x00000980, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x1, 0x00000007, 0x00000980, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x2, 0x00000100, 0x00000240, 0x00000000, 0x00000000
        ),
        /*
         * subleaves 3 and 4 are all-zero
         */
        cpuid_subleaf!(
            0xD, 0x5, 0x00000040, 0x00000340, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x6, 0x00000200, 0x00000380, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x7, 0x00000400, 0x00000580, 0x00000000, 0x00000000
        ),
        cpuid_leaf!(0x80000000, 0x80000021, 0x68747541, 0x444D4163, 0x69746E65),
        cpuid_leaf!(0x80000001, 0x00B00F21, 0x40000000, 0x440001F1, 0x25D3FBFF),
        cpuid_leaf!(0x80000002, 0x6469784F, 0x69562065, 0x61757472, 0x7554206C),
        cpuid_leaf!(0x80000003, 0x2D6E6972, 0x656B696C, 0x6F725020, 0x73736563),
        cpuid_leaf!(0x80000004, 0x2020726F, 0x20202020, 0x20202020, 0x00202020),
        cpuid_leaf!(0x80000005, 0xFF60FF40, 0xFF60FF40, 0x300C0140, 0x20080140),
        cpuid_leaf!(0x80000006, 0x40802040, 0x60804040, 0x04006140, 0x00409140),
        cpuid_leaf!(0x80000007, 0x00000000, 0x00000000, 0x00000000, 0x00000100),
        cpuid_leaf!(0x80000008, 0x00003030, 0x20000005, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000000A, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001A, 0x0000000A, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001B, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001C, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001F, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x80000021, 0x411D8C47, 0x00000000, 0x00000000, 0x00000000),
    ];

    // Turin V3, like Turin V2 before it, is a function of VM shape. Leaves
    // generally match, except for additional cache information in 0x8000_001D.
    const TURIN_V3_CPUID: [CpuidEntry; 34] = [
        cpuid_leaf!(0x0, 0x0000000D, 0x68747541, 0x444D4163, 0x69746E65),
        cpuid_leaf!(0x1, 0x00B00F21, 0x00000800, 0xF6F83203, 0x078BFBFF),
        cpuid_leaf!(0x5, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x6, 0x00000004, 0x00000000, 0x00000000, 0x00000000),
        cpuid_subleaf!(
            0x7, 0x0, 0x00000001, 0xF1BB03A9, 0x18005F42, 0x00000110
        ),
        cpuid_subleaf!(
            0x7, 0x1, 0x00000030, 0x00000000, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xB, 0x0, 0x00000000, 0x00000000, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xB, 0x1, 0x00000000, 0x00000000, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x0, 0x000000E7, 0x00000980, 0x00000980, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x1, 0x00000007, 0x00000980, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x2, 0x00000100, 0x00000240, 0x00000000, 0x00000000
        ),
        /*
         * subleaves 3 and 4 are all-zero
         */
        cpuid_subleaf!(
            0xD, 0x5, 0x00000040, 0x00000340, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x6, 0x00000200, 0x00000380, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x7, 0x00000400, 0x00000580, 0x00000000, 0x00000000
        ),
        cpuid_leaf!(0x80000000, 0x80000021, 0x68747541, 0x444D4163, 0x69746E65),
        cpuid_leaf!(0x80000001, 0x00B00F21, 0x40000000, 0x440001F1, 0x25D3FBFF),
        cpuid_leaf!(0x80000002, 0x6469784F, 0x69562065, 0x61757472, 0x7554206C),
        cpuid_leaf!(0x80000003, 0x2D6E6972, 0x656B696C, 0x6F725020, 0x73736563),
        cpuid_leaf!(0x80000004, 0x2020726F, 0x20202020, 0x20202020, 0x00202020),
        cpuid_leaf!(0x80000005, 0xFF60FF40, 0xFF60FF40, 0x300C0140, 0x20080140),
        cpuid_leaf!(0x80000006, 0x40802040, 0x60804040, 0x04008140, 0x00409140),
        cpuid_leaf!(0x80000007, 0x00000000, 0x00000000, 0x00000000, 0x00000100),
        cpuid_leaf!(0x80000008, 0x00003030, 0x20000005, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000000A, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001A, 0x0000000A, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001B, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001C, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_subleaf!(
            0x8000001D, 0x0, 0x00000121, 0x02C0003F, 0x0000003F, 0x00000000
        ),
        cpuid_subleaf!(
            0x8000001D, 0x1, 0x00000122, 0x01C0003F, 0x0000003F, 0x00000000
        ),
        cpuid_subleaf!(
            0x8000001D, 0x2, 0x00000143, 0x03C0003F, 0x000003FF, 0x00000002
        ),
        cpuid_subleaf!(
            0x8000001D, 0x3, 0x00000163, 0x03C0003F, 0x00001FFF, 0x00000001
        ),
        cpuid_leaf!(0x8000001E, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001F, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x80000021, 0x411DCC47, 0x00000000, 0x00000000, 0x00000000),
    ];

    #[derive(PartialEq, Debug)]
    struct CacheInfo {
        l1i_size_bytes: Option<u64>,
        l1d_size_bytes: Option<u64>,
        l2_size_bytes: Option<u64>,
        l3_size_bytes: Option<u64>,
    }

    fn read_ext5_ext6_cache_info(
        reader: &CpuId<CpuIdDump>,
    ) -> Option<CacheInfo> {
        let Some(l1_cache_params) = reader.get_l1_cache_and_tlb_info() else {
            return None;
        };

        let l2_l3_cache_params = reader
            .get_l2_l3_cache_and_tlb_info()
            .expect("leaf 8000_0006h is defined if 8000_0005h is");

        Some(CacheInfo {
            l1i_size_bytes: Some(
                u64::from(l1_cache_params.icache_size()) * 1024,
            ),
            l1d_size_bytes: Some(
                u64::from(l1_cache_params.dcache_size()) * 1024,
            ),
            l2_size_bytes: Some(
                u64::from(l2_l3_cache_params.l2cache_size()) * 1024,
            ),
            l3_size_bytes: Some(
                u64::from(l2_l3_cache_params.l3cache_size()) * 512 * 1024,
            ),
        })
    }

    fn read_ext1d_cache_info(reader: &CpuId<CpuIdDump>) -> Option<CacheInfo> {
        let Some(ext1d_info) = reader.get_cache_parameters() else {
            return None;
        };

        #[derive(Debug)]
        struct CacheIdent {
            ty: CacheType,
            level: u8,
        }
        fn ext1d_cache_size(
            cache_leaves: CacheParametersIter<CpuIdDump>,
            ident: CacheIdent,
        ) -> Option<u64> {
            let selected = cache_leaves
                .filter(|subleaf| {
                    subleaf.cache_type() == ident.ty
                        && subleaf.level() == ident.level
                })
                .collect::<Vec<_>>();

            let params = match selected.as_slice() {
                &[] => {
                    // No leaves matching `ident`.
                    return None;
                }
                &[subleaf] => {
                    // Exactly one leaf matching `ident`, we can proceed.
                    subleaf
                }
                other => {
                    // >1 leaf matching `ident`. Bogus leaves?
                    panic!(
                        "There should only be one cache parameters leaf \
                        per cache type. Found {} leaves for {:?}",
                        other.len(),
                        ident
                    );
                }
            };

            Some(
                u64::try_from(
                    params.coherency_line_size()
                        * params.associativity()
                        * params.sets()
                        * params.physical_line_partitions(),
                )
                .expect("usize can convert to u64"),
            )
        }

        let l1i_size_bytes = ext1d_cache_size(
            ext1d_info.clone(),
            CacheIdent { ty: CacheType::Instruction, level: 1 },
        );

        let l1d_size_bytes = ext1d_cache_size(
            ext1d_info.clone(),
            CacheIdent { ty: CacheType::Data, level: 1 },
        );

        let l2_size_bytes = ext1d_cache_size(
            ext1d_info.clone(),
            CacheIdent { ty: CacheType::Unified, level: 2 },
        );

        let l3_size_bytes = ext1d_cache_size(
            ext1d_info.clone(),
            CacheIdent { ty: CacheType::Unified, level: 3 },
        );

        Some(CacheInfo {
            l1i_size_bytes,
            l1d_size_bytes,
            l2_size_bytes,
            l3_size_bytes,
        })
    }

    // For CPUID leaves that indicate cache layout, check that they are
    // consistent either in value or at least our understanding of desired
    // reported values.
    //
    // Note this is not used to test `milan_rfd314` because its cache
    // descriptions are not consistent.
    fn check_caches_consistent(reader: &CpuId<CpuIdDump>, ncpu: u16) {
        let ext5_ext6_cache_info = read_ext5_ext6_cache_info(&reader);
        let ext1d_cache_info = read_ext1d_cache_info(&reader);

        if let (Some(ext5_ext6), Some(ext1d)) =
            (ext5_ext6_cache_info, ext1d_cache_info)
        {
            assert_eq!(ext5_ext6.l1i_size_bytes, ext1d.l1i_size_bytes);
            assert_eq!(ext5_ext6.l1d_size_bytes, ext1d.l1d_size_bytes);
            assert_eq!(ext5_ext6.l2_size_bytes, ext1d.l2_size_bytes);

            // See the comment on L3_KB_PER_VCPU, but we expect 8000_0006 and
            // 8000_001D to mean different things by their L3 size descriptions.
            if let (Some(package_l3), Some(per_ccd_l3)) =
                (ext5_ext6.l3_size_bytes, ext1d.l3_size_bytes)
            {
                let l3_per_vcpu = u64::from(L3_KB_PER_VCPU) * 1024;
                let l3_per_ccd = u64::from(L3_KB_PER_CCD) * 1024;
                // Matching assertion on Ext6 is implicit in later size check.
                assert!(per_ccd_l3.is_multiple_of(l3_per_vcpu));

                assert!(
                    per_ccd_l3 <= l3_per_ccd,
                    "per_ccd_l3 ({per_ccd_l3}) too large at {ncpu} vCPUs"
                );
                assert_eq!(
                    package_l3,
                    u64::from(ncpu) * l3_per_vcpu,
                    "package_l3 ({package_l3}) too large {ncpu} vCPUs"
                );
            }
        }
    }

    // Test that Turin V3 matches the predetermined CPUID leaves written above
    // (e.g. that the collection of builders behind `turin_v3` produce this
    // profile as used for testing and elsewhere).
    //
    // This platform is Turin V2, with the addition of x2APIC, correction of a
    // L2 associativity error, and the addition of leaf 8000_001D for more cache
    // information. See the theory comment in `turin_v3()` for much more.
    #[test]
    fn turin_v3_is_as_described() {
        let computed = dump_to_cpuid_entries(turin_v3(4).expect("valid cpus"));

        for (l, r) in TURIN_V3_CPUID.iter().zip(computed.as_slice().iter()) {
            eprintln!("comparing {:#08x}.{:?}", l.leaf, l.subleaf);
            assert_eq!(
                l, r,
                "leaf 0x{:08x} (subleaf? {:?}) did not match",
                l.leaf, l.subleaf
            );
        }
    }

    #[test]
    fn turin_v3_tolerates_all_vcpu_counts() {
        // turin_v2 has an implicit limit at 4096 vCPUs, which v3 inherits by
        // building on.
        for num_cpu in 0..=u16::MAX {
            let res = turin_v3(num_cpu);

            let cpuid = match res {
                Ok(cpuid) => cpuid,
                Err(err) => {
                    if num_cpu == 0 || num_cpu >= 4096 {
                        // Expected to not be able to instantiate CPUID for
                        // these vCPU numbers.
                        continue;
                    }

                    panic!(
                        "should be able to instantiate CPUID \
                        for {num_cpu} vCPUs: {err:?}"
                    );
                }
            };

            let reader = CpuId::with_cpuid_reader(cpuid);

            check_caches_consistent(&reader, num_cpu);
        }
    }

    // Test that Turin V2 matches the predetermined CPUID leaves written above
    // (e.g. that the collection of builders behind `turin_v2` produce this
    // profile as used for testing and elsewhere).
    //
    // This platform is Turin V1, but with the addition of leaves 8000_0005 and
    // 8000_0006 for cache information it turns out some guest software needs
    // for now. `turin_v2()` discusses the difference in more depth.
    #[test]
    fn turin_v2_is_as_described() {
        let computed = dump_to_cpuid_entries(turin_v2(4).expect("valid cpus"));

        for (l, r) in TURIN_V2_CPUID.iter().zip(computed.as_slice().iter()) {
            eprintln!("comparing {:#08x}.{:?}", l.leaf, l.subleaf);
            assert_eq!(
                l, r,
                "leaf 0x{:08x} (subleaf? {:?}) did not match",
                l.leaf, l.subleaf
            );
        }
    }

    #[test]
    fn turin_v2_tolerates_all_vcpu_counts() {
        // turin_v2 has an implicit limit at 4096 vCPUs.
        for i in 0..=u16::MAX {
            let res = turin_v2(i);
            if i < 4096 {
                assert!(res.is_ok());
            } else {
                assert!(res.is_err());
            }
        }
    }

    // Test that Turin V1 matches the predetermined CPUID leaves written above
    // (e.g. that the collection of builders behind `turin_v1` produce this
    // profile as used for testing and elsewhere).
    //
    // This is largely "baseline Milan" with Turin-specific additions.
    #[test]
    fn turin_v1_is_as_described() {
        let computed = dump_to_cpuid_entries(turin_v1());

        for (l, r) in TURIN_V1_CPUID.iter().zip(computed.as_slice().iter()) {
            eprintln!("comparing {:#08x}.{:?}", l.leaf, l.subleaf);
            assert_eq!(
                l, r,
                "leaf 0x{:08x} (subleaf? {:?}) did not match",
                l.leaf, l.subleaf
            );
        }
    }

    // Test that the initial RFD 314 definition matches what we compute as the
    // CPUID profile with that configuration in `milan_rfd314()`.
    #[test]
    fn milan_rfd314_is_as_described() {
        let computed = dump_to_cpuid_entries(milan_rfd314());

        // `milan_rfd314` sorts by leaf/subleaf, so everything *should* be in
        // the same order.. just a question if it's all the same:
        for (l, r) in MILAN_CPUID.iter().zip(computed.as_slice().iter()) {
            eprintln!("comparing {:#08x}.{:?}", l.leaf, l.subleaf);
            assert_eq!(
                l, r,
                "leaf 0x{:08x} (subleaf? {:?}) did not match",
                l.leaf, l.subleaf
            );
        }
    }

    // This CPUID leaf blob is what a guest booted on a Gimlet as of around
    // August 2025 would have gotten as its passed-through CPUID leaves.
    //
    // This is present only to validate initial CPU platforms work and in
    // particular that the initial specified-up-front CPU platform does not
    // differ in unexpected ways from what guests had been getting to that
    // point.
    const MILAN_BEFORE_RFD314: [CpuidEntry; 30] = [
        cpuid_leaf!(0x0, 0x00000010, 0x68747541, 0x444D4163, 0x69746E65),
        cpuid_leaf!(0x1, 0x00A00F11, 0x01020800, 0xFEDA3203, 0x178BFBFF),
        cpuid_leaf!(0x5, 0x00000040, 0x00000040, 0x00000003, 0x00000011),
        cpuid_leaf!(0x6, 0x00000004, 0x00000000, 0x00000000, 0x00000000),
        cpuid_subleaf!(
            0x7, 0x0, 0x00000000, 0x201003A9, 0x00000600, 0x00000000
        ),
        cpuid_subleaf!(
            0x7, 0x1, 0x00000000, 0x00000000, 0x00000000, 0x00000000
        ),
        // leaf B is missing, and leaf D is the synthetic topology Bhyve invents.
        cpuid_subleaf!(
            0xD, 0x0, 0x00000007, 0x00000340, 0x00000340, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x1, 0x00000001, 0x00000340, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0xD, 0x2, 0x00000100, 0x00000240, 0x00000000, 0x00000000
        ),
        // Include the all-zero leaf 10h explicitly so that the maximum standard
        // leaf matches below.
        cpuid_leaf!(0x10, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x80000000, 0x80000023, 0x68747541, 0x444D4163, 0x69746E65),
        cpuid_leaf!(0x80000001, 0x00A00F11, 0x40000000, 0x444031FB, 0x25D3FBFF),
        cpuid_leaf!(0x80000002, 0x20444D41, 0x43595045, 0x31373720, 0x36205033),
        cpuid_leaf!(0x80000003, 0x6F432D34, 0x50206572, 0x65636F72, 0x726F7373),
        cpuid_leaf!(0x80000004, 0x20202020, 0x20202020, 0x20202020, 0x00202020),
        cpuid_leaf!(0x80000005, 0xFF40FF40, 0xFF40FF40, 0x20080140, 0x20080140),
        cpuid_leaf!(0x80000006, 0x48002200, 0x68004200, 0x02006140, 0x08009140),
        cpuid_leaf!(0x80000007, 0x00000000, 0x00000000, 0x00000000, 0x00000100),
        cpuid_leaf!(0x80000008, 0x00003030, 0x00000007, 0x00000000, 0x00010007),
        cpuid_leaf!(0x8000000A, 0x00000001, 0x00008000, 0x00000000, 0x119BBCFF),
        cpuid_leaf!(0x80000019, 0xF040F040, 0xF0400000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001A, 0x00000006, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001B, 0x000003FF, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001C, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_subleaf!(
            0x8000001D, 0x00, 0x00004121, 0x0000003F, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0x8000001D, 0x01, 0x00004143, 0x0000003F, 0x00000000, 0x00000000
        ),
        cpuid_subleaf!(
            0x8000001D, 0x02, 0x00004163, 0x0000003F, 0x00000000, 0x00000000
        ),
        cpuid_leaf!(0x8000001E, 0x00000000, 0x00000000, 0x00000000, 0x00000000),
        cpuid_leaf!(0x8000001F, 0x0101FD3F, 0x00004173, 0x000001FD, 0x00000001),
        cpuid_leaf!(0x80000021, 0x0000204D, 0x00000000, 0x00000000, 0x00000000),
    ];

    // The difference between guests on Milan with Byhve default CPUID masking
    // and the profile defined by RFD 314 is *relatively* small, and mostly in
    // the direction of "Bhyve permitted things we wouldn't necessarily have
    // wanted to". This test enumerates the differences by adjusting the RFD 314
    // definition to match a snapshot of a pre-Milan-v1 guest, and why.
    #[test]
    fn milan_current_vs_rfd314_is_understood() {
        let mut cpuid = CpuId::with_cpuid_reader(milan_rfd314());

        let mut feature_info =
            cpuid.get_feature_info().expect("can get leaf 1h");
        // The representative CPUID dump happened to come from processor 1 on a
        // two-processor VM.
        feature_info.set_max_logical_processor_ids(2);
        feature_info.set_initial_local_apic_id(1);
        // TODO: Guests were told PCID was supported, but 314 says that it is
        // not supported..?
        feature_info.set_pcid(true);
        // The snapshot comes from a VM that enabled XSAVE.
        feature_info.set_oxsave(true);
        // The snapshot comes from a VM where HTT was dynamically managed to
        // "true".
        feature_info.set_htt(true);
        cpuid.set_feature_info(Some(feature_info)).expect("can set leaf 1h");

        let mut monitor_mwait =
            cpuid.get_monitor_mwait_info().expect("can get leaf 5h");
        // The monitor/mwait leaf was passed through non-zeroed even though
        // monitor/mwait support is hidden.
        monitor_mwait.set_smallest_monitor_line(0x40);
        monitor_mwait.set_largest_monitor_line(0x40);
        monitor_mwait.set_extensions_supported(1);
        monitor_mwait.set_interrupts_as_break_event(1);
        // These are "reserved" according to the AMD APM, but in practice look
        // quite similar to their Intel meaning...
        monitor_mwait.set_supported_c0_states(1);
        monitor_mwait.set_supported_c1_states(1);
        cpuid
            .set_monitor_mwait_info(Some(monitor_mwait))
            .expect("can set leaf 5h");

        let mut ext_features =
            cpuid.get_extended_feature_info().expect("can get leaf 7h");
        // Byhve didn't/doesn't pass ADX through from the host
        ext_features.set_adx(false);
        // ... or CLFLUSHOPT
        ext_features.set_clflushopt(false);
        // ... or CLWB.
        ext_features.set_clwb(false);

        // Likewise with FSRM.
        ext_features.set_fsrm(false);

        cpuid
            .set_extended_feature_info(Some(ext_features))
            .expect("can set leaf 7h");

        let mut ext_processor_features = cpuid
            .get_extended_processor_and_feature_identifiers()
            .expect("can get leaf 8000_0001h");
        // This is dynamically managed, true in the sampled VM.
        ext_processor_features.set_cmp_legacy(true);
        // Neither of these features are actually available to guests, but byhve
        // had been passing the CPUID bits through
        ext_processor_features.set_skinit(true);
        ext_processor_features.set_wdt(true);
        cpuid
            .set_extended_processor_and_feature_identifiers(Some(
                ext_processor_features,
            ))
            .expect("can set leaf 8000_0001h");

        let mut leaf = cpuid
            .get_processor_capacity_feature_info()
            .expect("can get leaf 8000_0008h");

        // Support for the instructions retired MSR was passed through by bhyve
        // even though the MSR itself is not available to guests.
        leaf.set_inst_ret_cntr_msr(true);

        // INVLPGB and RDPRU max were passed through even those instructions are not
        // supported.
        leaf.set_invlpgb_max_pages(7);
        leaf.set_max_rdpru_id(1);

        cpuid
            .set_processor_capacity_feature_info(Some(leaf))
            .expect("can set leaf 8000_0008h");

        // Set up L1 cache+TLB info (leaf 8000_0005h)
        let mut leaf = L1CacheTlbInfo::empty();

        leaf.set_itlb_2m_4m_size(0x40);
        leaf.set_itlb_2m_4m_associativity(0xff);
        leaf.set_dtlb_2m_4m_size(0x40);
        leaf.set_dtlb_2m_4m_associativity(0xff);

        leaf.set_itlb_4k_size(0x40);
        leaf.set_itlb_4k_associativity(0xff);
        leaf.set_dtlb_4k_size(0x40);
        leaf.set_dtlb_4k_associativity(0xff);

        leaf.set_dcache_line_size(0x40);
        leaf.set_dcache_lines_per_tag(0x01);
        leaf.set_dcache_associativity(0x08);
        leaf.set_dcache_size(0x20);

        leaf.set_icache_line_size(0x40);
        leaf.set_icache_lines_per_tag(0x01);
        leaf.set_icache_associativity(0x08);
        leaf.set_icache_size(0x20);

        cpuid
            .set_l1_cache_and_tlb_info(Some(leaf))
            .expect("can set leaf 8000_0005h");

        // Set up L2 and L3 cache+TLB info (leaf 8000_0006h)
        let mut leaf = L2And3CacheTlbInfo::empty();

        // Set up leaf 8000_0006h EAX
        leaf.set_itlb_2m_4m_size(0x200);
        leaf.set_itlb_2m_4m_associativity(0x2);
        leaf.set_dtlb_2m_4m_size(0x800);
        leaf.set_dtlb_2m_4m_associativity(0x4);

        // Set up leaf 8000_0006h EBX
        leaf.set_itlb_4k_size(0x200);
        leaf.set_itlb_4k_associativity(0x4);
        leaf.set_dtlb_4k_size(0x800);
        leaf.set_dtlb_4k_associativity(0x6);

        // Set up leaf 8000_0006h ECX
        leaf.set_l2cache_line_size(0x40);
        leaf.set_l2cache_lines_per_tag(0x1);
        leaf.set_l2cache_associativity(0x6);
        leaf.set_l2cache_size(0x0200);

        // Set up leaf 8000_0006h EDX
        leaf.set_l3cache_line_size(0x40);
        leaf.set_l3cache_lines_per_tag(0x1);
        leaf.set_l3cache_associativity(0x9);
        leaf.set_l3cache_size(0x0200);

        cpuid
            .set_l2_l3_cache_and_tlb_info(Some(leaf))
            .expect("can set leaf 8000_0006h");

        // Set up TLB information for 1GiB pages (leaf 8000_0019h)
        let mut leaf = Tlb1gbPageInfo::empty();
        leaf.set_dtlb_l1_1gb_associativity(0xF);
        leaf.set_dtlb_l1_1gb_size(0x40);
        leaf.set_itlb_l1_1gb_associativity(0xF);
        leaf.set_itlb_l1_1gb_size(0x40);
        leaf.set_dtlb_l2_1gb_associativity(0xF);
        leaf.set_dtlb_l2_1gb_size(0x40);
        leaf.set_itlb_l2_1gb_associativity(0);
        leaf.set_itlb_l2_1gb_size(0);
        cpuid
            .set_tlb_1gb_page_info(Some(leaf))
            .expect("can set leaf 8000_0019h");

        let mut processor_topo = cpuid
            .get_processor_topology_info()
            .expect("can get leaf 8000_001Eh");
        // The synthetic topology describes caches that make for a system
        // topology like "two sockets with single-core processors each" - caches
        // are allegedly not shared across cores (even L3!).
        processor_topo.set_threads_per_core(1);
        cpuid
            .set_processor_topology_info(Some(processor_topo))
            .expect("can set leaf 8000_001Eh");

        let mut ext_features_2 = cpuid
            .get_extended_feature_identification_2()
            .expect("can get leaf 8000_0021h");
        // Bhyve passed through the feature bit for this MSR, though the MSR itself
        // is not allowed.
        ext_features_2.set_prefetch_ctl_msr(true);
        // Bhyve passed through the feature bit for SMM page config lock, though
        // guests cannot actually control it.
        ext_features_2.set_smm_pg_cfg_lock(true);
        cpuid
            .set_extended_feature_identification_2(Some(ext_features_2))
            .expect("can set leaf 8000_0021h");

        // Some leaves are unwieldy or impossible to tweak in place with nice
        // `raw-cpuid` helpers, so we'll just fix up CPUID leaves directly in
        // those cases.

        // Some non-feature tweaks:
        let mut dump = cpuid.into_source();

        // Leaf B is not passed through from the host on AMD systems:
        // https://www.illumos.org/issues/17529
        dump.set_leaf(0xB, None);

        // Leaf D (extended state information) doesn't have a nice read/write API in
        // `rust-cpuid`, so adjust expectations more manually..
        //
        // Guests had `xsavec` and `xgetbv w/ ecx=1` hidden before.
        let mut ext_state = dump.cpuid2(0xD, 1);
        ext_state.eax &= !0x0000_0006;
        dump.set_subleaf(0xD, 1, Some(ext_state));

        // SVM features were not zeroed, but the SVM bit itself was not passed
        // through.
        let mut svm = CpuIdResult::empty();
        svm.eax = 0x0000_0001;
        svm.ebx = 0x0000_8000;
        svm.ecx = 0x0000_0000;
        svm.edx = 0x119B_BCFF;
        dump.set_leaf(0x8000_000A, Some(svm));

        // IBS capabilities were not zeroed, but the IBS MSRs are not
        // guest-accessible.
        let mut ibs = CpuIdResult::empty();
        ibs.eax = 0x0000_03FF;
        ibs.ebx = 0x0000_0000;
        ibs.ecx = 0x0000_0000;
        ibs.edx = 0x0000_0000;
        dump.set_leaf(0x8000_001B, Some(ibs));

        // The "cores sharing cache" bits under leaf 8000_001D are somewhat dynamic.
        // For L1 and L2 caches, these are the number of threads per core, and for
        // L3 this is threads in the virtual processor. The representative VM had
        // two cores, which is presented as an SMT pair, so all levels read as 2.
        //
        // This is stored as one minus the actual value at each level, so one core
        // is a bit pattern of all zeroes. The "cores sharing cache" field starts at
        // bit 14. So we want to store the bit pattern `0...1` at that offset. There
        // isn't a nice way to patch this into an existing cache topology in
        // `raw_cpuid`, so we have to get a bit gross with it..
        for level in 0..3 {
            let mut leaf = dump.cpuid2(0x8000_001D, level);
            // Mask out all the bits for "cores sharing cache"
            leaf.eax &= !0x03ffc000;
            leaf.eax |= 1 << 14;
            dump.set_subleaf(0x8000_001D, level, Some(leaf));
        }

        // Memory encryption features were not zeroed, but the feature itself is not
        // supported.
        let mut sme = CpuIdResult::empty();
        sme.eax = 0x0101_FD3F;
        sme.ebx = 0x0000_4173;
        sme.ecx = 0x0000_01FD;
        sme.edx = 0x0000_0001;
        dump.set_leaf(0x8000_001F, Some(sme));

        // Milan has standard leaves up to 0x10, but Bhyve zeroes out the last few.
        // Nothing reduces the max standard leaf, so guests saw a different value
        // than the `0x0000000D` that RFD 314 describes. To get here with
        // `raw_cpuid`, add a zeroed out leaf "0x10" to drag the max standard leaf
        // that high.
        dump.set_leaf(0x10, Some(CpuIdResult::empty()));

        // Similar to above, extended leaves go to 0x8000_0021, but hardware goes up
        // to 0x8000_0023 and when zeroing the last few leaves the max valid leaf
        // did not get moved back down. Add a zeroed out leaf "0x8000_0023" to drag
        // the max extended leaf as high as before.
        dump.set_leaf(0x8000_0023, Some(CpuIdResult::empty()));

        let computed = dump_to_cpuid_entries(dump);

        // `milan_rfd314` sorts by leaf/subleaf, so everything *should* be in the
        // same order.. just a question if it's all the same:
        for (l, r) in MILAN_BEFORE_RFD314.iter().zip(computed.as_slice().iter())
        {
            eprintln!("comparing {:#08x}.{:?}", l.leaf, l.subleaf);
            assert_eq!(
                l, r,
                "leaf 0x{:08x} (subleaf? {:?}) did not match",
                l.leaf, l.subleaf
            );
        }
    }
}
