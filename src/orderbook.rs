#![allow(dead_code)]

use std::{mem::MaybeUninit, ptr};

pub type Price = f64;
pub type Volume = f64;

#[derive(Debug, Clone, Copy)]
pub enum Side {
    Bid,
    Ask,
}

#[derive(Debug, Clone, Copy)]
struct PriceLevel {
    price: Price,
    size: Volume,
}

impl PriceLevel {
    #[inline(always)]
    fn new(price: Price, size: Volume) -> Self {
        Self { price, size }
    }
}

// Keep more than 10 so that deletions at top-of-book can be replenished
// without needing the full exchange book.
//
// NOTE: For validating reconstruction against a top-10 ground truth stream,
// this must be large enough that top-of-book levels can be replenished after
// deletions without "falling off" the retained window.
pub const MAX_LEVELS: usize = 512;

/// Fixed-depth L2 view (keeps best `MAX_LEVELS` levels per side).
pub struct OrderBookL2 {
    pub ts_ms: u64,
    bids: [MaybeUninit<PriceLevel>; MAX_LEVELS],
    asks: [MaybeUninit<PriceLevel>; MAX_LEVELS],
    bid_depth: usize,
    ask_depth: usize,
}

impl Default for OrderBookL2 {
    fn default() -> Self {
        Self::new()
    }
}

impl OrderBookL2 {
    pub fn new() -> Self {
        Self {
            ts_ms: 0,
            bids: [MaybeUninit::uninit(); MAX_LEVELS],
            asks: [MaybeUninit::uninit(); MAX_LEVELS],
            bid_depth: 0,
            ask_depth: 0,
        }
    }

    pub fn clear(&mut self) {
        self.bid_depth = 0;
        self.ask_depth = 0;
        for level in &mut self.bids {
            *level = MaybeUninit::uninit();
        }
        for level in &mut self.asks {
            *level = MaybeUninit::uninit();
        }
    }

    /// Maintains sorted levels (worst → best, best at end).
    pub fn update_level(&mut self, side: Side, price: Price, size: Volume) {
        const PRICE_EPS: f64 = 1e-12;
        const SIZE_EPS: f64 = 0.0;

        debug_assert!(price.is_finite());
        debug_assert!(size.is_finite());

        let (levels, depth) = match side {
            Side::Bid => (&mut self.bids, &mut self.bid_depth),
            Side::Ask => (&mut self.asks, &mut self.ask_depth),
        };

        let n = *depth;

        // Find either:
        //  - exact match (within eps), or
        //  - insertion point (first element that should come *after* incoming)
        let mut ins = n;
        for i in 0..n {
            let px = unsafe { levels[i].assume_init_ref().price };

            if (px - price).abs() < PRICE_EPS {
                // found existing
                if size <= SIZE_EPS {
                    // delete: shift left
                    unsafe {
                        let base = levels.as_mut_ptr();
                        ptr::copy(base.add(i + 1), base.add(i), n - i - 1);
                    }
                    *depth -= 1;

                    // enforce ">= depth is uninit" invariant
                    levels[*depth] = MaybeUninit::uninit();
                } else {
                    // update only: now take &mut safely (no shifting)
                    unsafe { levels[i].assume_init_mut().size = size };
                }
                return;
            }

            let should_insert_before = match side {
                Side::Bid => px > price + PRICE_EPS, // bids are ascending (worst->best)
                Side::Ask => px < price - PRICE_EPS, // asks are descending (worst->best)
            };

            if should_insert_before {
                ins = i;
                break;
            }
        }

        // Not found: insert unless delete
        if size <= SIZE_EPS {
            return;
        }

        // If full and not better than worst, ignore
        if n == MAX_LEVELS {
            let worst_px = unsafe { levels[0].assume_init_ref().price };
            let incoming_is_better = match side {
                Side::Bid => price > worst_px + PRICE_EPS,
                Side::Ask => price < worst_px - PRICE_EPS,
            };
            if !incoming_is_better {
                return;
            }

            // Drop worst: shift left by 1 (depth stays MAX_LEVELS)
            unsafe {
                let base = levels.as_mut_ptr();
                ptr::copy(base.add(1), base.add(0), n - 1);
            }

            // After dropping worst, insertion index shifts by -1 (clamped at 0)
            ins = ins.saturating_sub(1);
            // And now we insert into range [0..n-1], with last slot free.
            unsafe {
                let base = levels.as_mut_ptr();
                ptr::copy(base.add(ins), base.add(ins + 1), (n - 1) - ins);
            }
            levels[ins] = MaybeUninit::new(PriceLevel::new(price, size));
            return;
        }

        // Has capacity: shift right to open hole at ins
        unsafe {
            let base = levels.as_mut_ptr();
            ptr::copy(base.add(ins), base.add(ins + 1), n - ins);
        }
        levels[ins] = MaybeUninit::new(PriceLevel::new(price, size));
        *depth += 1;
    }

    pub fn levels_best_to_worst(&self, side: Side) -> Vec<(f64, f64)> {
        let (arr, depth) = match side {
            Side::Bid => (&self.bids, self.bid_depth),
            Side::Ask => (&self.asks, self.ask_depth),
        };
        let mut out = Vec::with_capacity(depth);
        for i in 0..depth {
            let lvl = unsafe { arr[i].assume_init_ref() };
            out.push((lvl.price, lvl.size));
        }
        out.reverse(); // best first
        out
    }

    pub fn top_n_best(&self, n: usize) -> (Vec<(f64, f64)>, Vec<(f64, f64)>) {
        let bids = self.levels_best_to_worst(Side::Bid);
        let asks = self.levels_best_to_worst(Side::Ask);
        (bids.into_iter().take(n).collect(), asks.into_iter().take(n).collect())
    }
}

/// Apply a Binance depthUpdate (bids/asks arrays) to a local fixed-depth book.
///
/// This matches the reference logic in `HFT_alphas/binance_data_collector/src/orderbook.rs` (lines ~230-244).
#[inline(always)]
pub fn on_binance_depth_update(
    book: &mut OrderBookL2,
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
    event_time_ms: u64,
) {
    for &(px, qty) in bids {
        book.update_level(Side::Bid, px, qty);
    }
    for &(px, qty) in asks {
        book.update_level(Side::Ask, px, qty);
    }
    book.ts_ms = event_time_ms;
}


