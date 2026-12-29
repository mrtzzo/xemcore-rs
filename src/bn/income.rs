//! Binance income endpoint (Go: internal/bn/income.go).
use super::errors::*;
use super::rest::{finite_decimal, Client, Params};
use crate::xt;
use std::collections::HashMap;
use std::sync::atomic::Ordering;

/// Exchange cash-flow row. Amount is signed (negative = paid).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct IncomeRec {
    pub symbol: String,
    pub typ: String,
    pub asset: String,
    pub amount: f64,
    pub time: i64,
    pub tran: String,
}

impl Client {
    pub async fn income(&self, sym: &str, typ: &str, from: i64, to: i64) -> Result<Vec<IncomeRec>> {
        use chrono::{Datelike, TimeZone, Timelike, Utc};
        let now = Utc
            .timestamp_millis_opt(xt::now_ms() + self.offset.load(Ordering::SeqCst))
            .unwrap();
        const WEEK: i64 = 7 * 24 * 3600 * 1000;
        const LIMIT: usize = 1000;
        let mut to = if to <= 0 { now.timestamp_millis() } else { to };
        let mut from = if from <= 0 { to - WEEK + 1 } else { from };
        if from > to {
            return Ok(Vec::new());
        }
        // Go: now.AddDate(0, -3, 0)
        let mut y = now.year();
        let mut m = now.month() as i32 - 3;
        if m <= 0 {
            m += 12;
            y -= 1;
        }
        let cutoff = Utc
            .with_ymd_and_hms(
                y,
                m as u32,
                now.day(),
                now.hour(),
                now.minute(),
                now.second(),
            )
            .unwrap()
            .timestamp_millis();
        if from < cutoff {
            return Err(Error::Other(format!(
                "income {}: requested range exceeds Binance's 3-month retention",
                sym
            )));
        }
        let mut seen: HashMap<(String, String), IncomeRec> = HashMap::new();
        let mut out: Vec<IncomeRec> = Vec::new();
        let mut lo = from;
        while lo <= to {
            let hi = lo + (to - lo).min(WEEK - 1);
            let mut page = 1;
            loop {
                if page > 128 {
                    return Err(Error::Other(format!(
                        "income {}: too many pages for {}..{}",
                        sym, lo, hi
                    )));
                }
                let mut q = Params::new();
                q.insert("startTime".into(), lo.to_string());
                q.insert("endTime".into(), hi.to_string());
                q.insert("limit".into(), "1000".into());
                q.insert("page".into(), page.to_string());
                if !sym.is_empty() {
                    q.insert("symbol".into(), sym.into());
                }
                if !typ.is_empty() {
                    q.insert("incomeType".into(), typ.into());
                }
                let b = self.signed("GET", "/fapi/v1/income", Some(&q)).await?;
                let raw: Vec<serde_json::Value> =
                    serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
                let n = out.len();
                for r in &raw {
                    let gs = |k: &str| r.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
                    let time = r.get("time").and_then(|x| x.as_i64()).unwrap_or(0);
                    let rsym = gs("symbol");
                    let rtyp = gs("incomeType");
                    if time < lo
                        || time > hi
                        || (!sym.is_empty() && rsym != sym)
                        || (!typ.is_empty() && rtyp != typ)
                    {
                        continue;
                    }
                    let tran_raw: String = match r.get("tranId") {
                        Some(serde_json::Value::String(s)) => s.clone(),
                        Some(serde_json::Value::Number(n)) => n.to_string(),
                        _ => String::new(),
                    };
                    let tran: u64 = match tran_raw.trim_matches('"').parse() {
                        Ok(v) => v,
                        Err(_) => {
                            return Err(Error::Other(format!(
                                "income {}: malformed record at {}",
                                sym, time
                            )));
                        }
                    };
                    let amount = match finite_decimal(&gs("income")) {
                        Some(a) => a,
                        None => {
                            return Err(Error::Other(format!(
                                "income {}: malformed record at {}",
                                sym, time
                            )));
                        }
                    };
                    if rtyp.is_empty() {
                        return Err(Error::Other(format!(
                            "income {}: malformed record at {}",
                            sym, time
                        )));
                    }
                    let v = IncomeRec {
                        symbol: rsym,
                        typ: rtyp,
                        asset: gs("asset"),
                        amount,
                        time,
                        tran: tran.to_string(),
                    };
                    let k = (v.typ.clone(), v.tran.clone());
                    if let Some(prev) = seen.get(&k) {
                        if *prev != v {
                            return Err(Error::Other(format!(
                                "income {}: inconsistent transaction {}",
                                sym, v.tran
                            )));
                        }
                        continue;
                    }
                    seen.insert(k, v.clone());
                    out.push(v);
                }
                if raw.len() < LIMIT {
                    break;
                }
                if out.len() == n {
                    return Err(Error::Other(format!(
                        "income {}: page {} made no progress",
                        sym, page
                    )));
                }
                page += 1;
            }
            if hi == to {
                break;
            }
            lo = hi + 1;
        }
        let _ = &mut from;
        out.sort_by(|a, b| {
            if a.time == b.time {
                a.tran.cmp(&b.tran)
            } else {
                a.time.cmp(&b.time)
            }
        });
        Ok(out)
    }
}
