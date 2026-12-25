//! Free space that is taken out of the pool while the disks are told of it.
use std::time::Instant;

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use super::*;

const STRIPE: u64 = 6;
const PHASE: u64 = RESERVED_BLOCKS % STRIPE;
const GROUP: u64 = 4 * STRIPE;
const DEVICE_BLOCKS: u64 = 16_392;

fn allocator() -> SpaceAllocator {
    let bytes = DEVICE_BLOCKS * BLOCK_SIZE as u64;
    let allocator = SpaceAllocator::new_with_exact_regions(bytes, 1, 4);
    allocator.set_stripe_geometry(STRIPE as u32, PHASE as u32);
    assert!(allocator.region_count() > 1);
    allocator
}

fn blocks(extents: &[Extent]) -> impl Iterator<Item = usize> + '_ {
    extents.iter().flat_map(|e| e.start.0 as usize..e.end_pba().0 as usize)
}

/// One walk to its end. Tells the disks of all it finds.
fn tell_all(allocator: &SpaceAllocator, mut walk: UntoldWalk) -> Vec<Extent> {
    let mut all = Vec::new();
    while !walk.is_over() {
        let taken = allocator.take_untold(&mut walk, 16);
        allocator.give_back_told(&taken, true);
        all.extend(taken);
    }
    all
}

/// Every group whose blocks are all free. One over the end of a region is in none.
fn free_groups(allocator: &SpaceAllocator, in_use: &[bool]) -> Vec<std::ops::Range<usize>> {
    let layout = allocator.regions.layout();
    let groups = (1..DEVICE_BLOCKS / GROUP).map(|group| group * GROUP - PHASE);
    let groups = groups.filter(|start| layout.of(*start) == layout.of(start + GROUP - 1));
    let groups = groups.map(|start| start as usize..(start + GROUP) as usize);
    groups.filter(|group| !in_use[group.clone()].contains(&true)).collect()
}

#[test]
fn each_free_group_is_told_once_until_it_was_in_use() {
    let mut rng = StdRng::seed_from_u64(3);
    let allocator = allocator();
    let mut live: Vec<Extent> = Vec::new();
    let mut in_use = vec![false; DEVICE_BLOCKS as usize];
    // Known to the disks, and not written since.
    let mut told = vec![false; DEVICE_BLOCKS as usize];
    for round in 0..60 {
        for _ in 0..rng.gen_range(0..400) {
            if rng.gen_bool(0.5) {
                if let Ok(extent) = allocator.allocate_exact_extent_for_lane(0, rng.gen_range(1..40)) {
                    live.push(extent);
                }
            } else if !live.is_empty() {
                let extent = live.swap_remove(rng.gen_range(0..live.len()));
                blocks(&[extent]).for_each(|pba| told[pba] = false);
                allocator.free_extent(extent).unwrap();
            }
        }
        // What a lane keeps for itself was in use as far as the pool knows.
        for extent in allocator.lane_extent_caches[0].lock().unwrap().iter() {
            blocks(&[*extent]).for_each(|pba| told[pba] = false);
        }
        allocator.drain_lane_caches();
        in_use.fill(false);
        blocks(&live).for_each(|pba| in_use[pba] = true);

        let least = [1, 2 * GROUP, 10 * GROUP][round % 3];
        let mut walk = UntoldWalk::new(least, false);
        while !walk.is_over() {
            let runs = rng.gen_range(1..20);
            // A long run is told of in pieces.
            let most = allocator.free_block_count() / 16 / runs as u64 / GROUP;
            let taken = allocator.take_untold(&mut walk, runs);
            assert!(taken.len() <= runs);
            for extent in &taken {
                assert_eq!((extent.start.0 + PHASE) % GROUP, 0);
                assert_eq!(u64::from(extent.count) % GROUP, 0);
                assert!(u64::from(extent.count) / GROUP >= (least / GROUP).min(most));
                let pbas: Vec<usize> = blocks(&[*extent]).collect();
                assert!(pbas.iter().all(|pba| !in_use[*pba]), "{extent:?} is in use");
                for group in pbas.chunks(GROUP as usize) {
                    assert!(group.iter().any(|pba| !told[*pba]), "{group:?} again");
                }
            }
            // Nobody gets what is out.
            blocks(&taken).for_each(|pba| {
                assert!(!in_use[pba]);
                in_use[pba] = true;
            });
            let mut others = Vec::new();
            for _ in 0..rng.gen_range(0..4) {
                others.extend(allocator.allocate_extent(rng.gen_range(1..60)));
            }
            assert!(blocks(&others).all(|pba| !in_use[pba]));
            // It is free, so it cannot be freed or retired.
            for extent in &taken {
                let block = Pba(extent.start.0 + u64::from(extent.count) / 2);
                assert!(allocator.is_free(block) && allocator.is_extent_free(*extent));
                let twice = [Extent::single(block)];
                assert_eq!(allocator.retire_extents_batch(&twice, Instant::now()).1, twice);
                assert_eq!(allocator.free_extents_batch(&twice).1, twice);
            }
            blocks(&taken).for_each(|pba| in_use[pba] = false);
            blocks(&others).for_each(|pba| told[pba] = false);
            allocator.free_extents_batch(&others);

            let done = rng.gen_bool(0.8);
            allocator.give_back_told(&taken, done);
            blocks(&taken).for_each(|pba| told[pba] |= done);
        }
        tell_all(&allocator, UntoldWalk::new(1, false));
        for group in free_groups(&allocator, &in_use) {
            told[group].fill(true);
        }
        assert_eq!(tell_all(&allocator, UntoldWalk::new(1, false)), vec![]);
        allocator.assert_free_sets_consistent();
        let used = in_use.iter().filter(|used| **used).count() as u64;
        assert_eq!(allocator.allocated_block_count(), used);
        assert_eq!(allocator.free_block_count(), DEVICE_BLOCKS - RESERVED_BLOCKS - used);
    }
    let used = blocks(&live).count() as u64;
    assert!(used > 1000);
    live.drain(..).for_each(|extent| allocator.free_extent(extent).unwrap());
    let last = tell_all(&allocator, UntoldWalk::new(1, false));
    let at_the_ends = allocator.region_count() as u64 * 2 * GROUP;
    assert!(blocks(&last).count() as u64 + at_the_ends >= used);
    // One piece again, and what a region has below its first stripe.
    assert!(allocator.pool_extent_count() <= 2 * allocator.region_count());
}

#[test]
fn a_region_in_which_little_was_freed_can_wait() {
    let allocator = allocator();
    let quiet = || UntoldWalk::new(1, true);
    // The first look is at everything.
    assert!(!tell_all(&allocator, quiet()).is_empty());
    let extent = allocator.allocate_exact_extent_for_lane(0, 96).unwrap();
    allocator.free_extent(Extent::new(extent.start, 8)).unwrap();
    assert_eq!(tell_all(&allocator, quiet()), vec![]);
    allocator.free_extent(Extent::new(Pba(extent.start.0 + 8), 88)).unwrap();
    let told = tell_all(&allocator, quiet());
    assert!(told.iter().any(|e| e.start < extent.end_pba() && extent.start < e.end_pba()));
    assert!(told.iter().map(|e| u64::from(e.count)).sum::<u64>() <= 96 + 2 * GROUP);
    assert_eq!(tell_all(&allocator, quiet()), vec![]);
}

#[test]
fn the_last_free_space_is_for_the_writers() {
    let allocator = allocator();
    while allocator.free_block_count() > 200 {
        allocator.allocate_extent(96).unwrap();
    }
    let mut walk = UntoldWalk::new(1, false);
    assert_eq!(allocator.take_untold(&mut walk, 64), vec![]);
    assert!(walk.is_over());
}

#[test]
fn a_long_run_is_told_in_pieces() {
    let blocks = 1 << 24;
    let allocator = SpaceAllocator::new(blocks * BLOCK_SIZE as u64, 1);
    allocator.set_stripe_geometry(STRIPE as u32, PHASE as u32);
    let mut walk = UntoldWalk::new(1, false);
    let taken = allocator.take_untold(&mut walk, 64);
    assert_eq!(taken.len(), 64);
    assert!(taken.iter().all(|extent| u64::from(extent.count) <= 1024 * STRIPE));
    allocator.give_back_told(&taken, true);
    let told: u64 = tell_all(&allocator, walk).iter().map(|e| u64::from(e.count)).sum();
    let at_the_ends = allocator.region_count() as u64 * 2 * GROUP;
    assert!(told + 64 * 1024 * STRIPE + at_the_ends >= blocks);
}

/// A group of several would not fit into what a region has of them.
#[test]
fn long_stripes_are_told_one_by_one() {
    let (stripe, regions, region_stripes) = (384, 384, 11);
    let blocks = stripe * region_stripes * regions;
    let bytes = blocks * BLOCK_SIZE as u64;
    let allocator = SpaceAllocator::new_with_exact_regions(bytes, 1, regions as usize);
    allocator.set_stripe_geometry(stripe as u32, 0);
    let told = tell_all(&allocator, UntoldWalk::new(1, false));
    assert!(told.iter().all(|extent| u64::from(extent.count) % stripe == 0));
    let told: u64 = told.iter().map(|extent| u64::from(extent.count)).sum();
    assert!(told * 10 > blocks * 9, "{told} of {blocks}");

    let extent = allocator.allocate_exact_extent_for_lane(0, 3 * stripe as u32).unwrap();
    allocator.drain_lane_caches();
    allocator.free_extent(extent).unwrap();
    assert!(!tell_all(&allocator, UntoldWalk::new(1, true)).is_empty());
}

#[test]
fn without_stripes_there_is_nothing_to_tell() {
    let allocator = SpaceAllocator::new(DEVICE_BLOCKS * BLOCK_SIZE as u64, 1);
    let mut walk = UntoldWalk::new(1, false);
    assert_eq!(allocator.take_untold(&mut walk, 64), vec![]);
    assert!(walk.is_over());
}
