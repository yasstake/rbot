// Copyright(c) 2022-2023. yasstake. All rights reserved.

use std::fs::File;
use std::io::{BufReader, Cursor, Read};
use std::path::PathBuf;

use crate::common::{OrderSide, Trade};
use crate::common::{time_string, MicroSec, SEC};
use csv::ReaderBuilder;
use flate2::read::GzDecoder;
use polars::prelude::DataFrame;
use polars::prelude::Duration;
use polars::prelude::DynamicGroupOptions;
use polars::prelude::NamedFrom;
use polars::prelude::Series;
use polars::prelude::SortMultipleOptions;
use polars::series::IsSorted;

use polars::lazy::prelude::IntoLazy;
use polars::lazy::prelude::{col, LazyFrame};
use polars::time::ClosedWindow;

use anyhow::anyhow;

#[allow(non_upper_case_globals)]
#[allow(non_snake_case)]
pub mod KEY {
    pub const timestamp: &str = "timestamp";

    // for trade
    pub const price: &str = "price";
    pub const size: &str = "size";
    pub const order_side: &str = "order_side";
    // pub const liquid: &str = "liquid";
    #[allow(unused)]
    pub const id: &str = "id";

    // for ohlcv
    pub const open: &str = "open";
    pub const high: &str = "high";
    pub const low: &str = "low";
    pub const close: &str = "close";
    pub const volume: &str = "volume";
    #[allow(unused)]
    pub const sell_volume: &str = "sell_volume";
    #[allow(unused)]
    pub const sell_count: &str = "sell_count";
    #[allow(unused)]
    pub const buy_volume: &str = "buy_volume";
    #[allow(unused)]
    pub const buy_count: &str = "buy_count";
    pub const start_time: &str = "start_time";
    pub const end_time: &str = "end_time";
    pub const count: &str = "count";
}

/// Convert DataFrame to Parquet format and save it to the specified path.
pub fn df_to_parquet(df: &mut DataFrame, target_path: &PathBuf) -> anyhow::Result<i64> {
    let mut target_path = target_path.clone();
    target_path.set_extension("parquet");
    let mut tmp = tempfile::NamedTempFile::new_in(target_path.parent().unwrap_or(std::path::Path::new(".")))?;
    ParquetWriter::new(tmp.as_file_mut()).finish(df)?;
    tmp.persist(&target_path)?;

    Ok(df.shape().0 as i64)
}

/// This function reads a Parquet file and converts it into a DataFrame.
pub fn parquet_to_df(path: &PathBuf) -> anyhow::Result<DataFrame> {
    let file = File::open(path)?;

    let df = ParquetReader::new(file).finish()?;

    Ok(df)
}


fn has_csv_header(source_path: &PathBuf) -> anyhow::Result<bool> {
    let suffix = source_path.extension().unwrap_or_default();
    let suffix = suffix.to_ascii_lowercase();

    if suffix == "csv" {
        let file = File::open(source_path)?;
        let reader = BufReader::new(file);

        let csv = ReaderBuilder::new().has_headers(true).from_reader(reader);
        return Ok(csv.has_headers())
    }
    else if suffix == "gz" {
        let file = File::open(source_path)?;
        let decoder = GzDecoder::new(file);
        let reader = BufReader::new(decoder);

        let csv = ReaderBuilder::new().has_headers(true).from_reader(reader);
        return Ok(csv.has_headers())
    }
    else if suffix == "zip" {
        let file = File::open(source_path)?;
        let mut archive = ZipArchive::new(file)?;

        // Assuming there's only one file in the zip
        let csv_file = archive.by_index(0)?;
        let mut csv = ReaderBuilder::new().has_headers(false).from_reader(csv_file);
        let first = csv.records().next().ok_or_else(|| anyhow!("empty archive"))??;
        let field = first.get(0).ok_or_else(|| anyhow!("missing first column"))?;
        // Binance spot ZIP files start directly with a numeric trade ID.
        return Ok(matches!(field.trim().to_ascii_lowercase().as_str(), "id" | "trade_id" | "tradeid"))
    }

    Err(anyhow!("unsupported file type {:?}", source_path))
}


/// import csv format into dataframe
pub fn csv_to_df(source_path: &PathBuf) -> anyhow::Result<DataFrame> {
    let has_header = has_csv_header(source_path)?;

    log::debug!("reading csv file = {:?}, header = {:?}", source_path, has_header);

    let suffix = source_path.extension().unwrap_or_default();
    let suffix = suffix.to_ascii_lowercase();

    if suffix == "gz" || suffix == "csv" {
        let df = CsvReadOptions::default()
            .with_has_header(has_header)
            .try_into_reader_with_file_path(Some(source_path.clone()))?
            .finish()?;

        return Ok(df);
    } else if suffix == "zip" {
        let file = File::open(source_path)?;
        let mut archive = ZipArchive::new(file)?;

        // Assuming there's only one file in the zip
        let mut csv_file = archive.by_index(0)?;
        let mut csv_data = Vec::new();

        csv_file.read_to_end(&mut csv_data)?;
        let cursor = Cursor::new(csv_data);

        let df = CsvReadOptions::default()
            .with_has_header(has_header)
            .into_reader_with_file_handle(cursor)
            .finish()?;

        return Ok(df);
    }

    Err(anyhow!("Unknown file type {:?}", source_path))
    //let lazy = LazyCsvReader::new(source_path).with_has_header(has_header).finish()?;
}

/*
/// Cutoff start_time to end_time(not include)
pub fn select_df(df: &DataFrame, start_time: MicroSec, end_time: MicroSec) -> DataFrame {
    log::debug!(
        "Select from {} -> {}",
        time_string(start_time),
        time_string(end_time)
    );
    if start_time == 0 && end_time == 0 {
        log::debug!("preserve select df");
        return df.clone();
    }

    let mask: ChunkedArray<BooleanType>;

    if start_time == 0 {
        mask = df.column(KEY::timestamp).unwrap().lt(end_time).unwrap();
    } else if end_time == 0 {
        mask = df
            .column(KEY::timestamp)
            .unwrap()
            .gt_eq(start_time)
            .unwrap();
    } else {
        mask = df
            .column(KEY::timestamp)
            .unwrap()
            .gt_eq(start_time)
            .unwrap()
            & df.column(KEY::timestamp).unwrap().lt(end_time).unwrap();
    }

    let df = df.filter(&mask).unwrap();

    return df;
}
*/

/// Mark the rows as ordered by time if they are. Selecting a period from a marked frame is a
/// binary search instead of a scan, and so are its first and last time.
pub fn mark_time_order(df: &mut DataFrame) -> anyhow::Result<()> {
    let time = df.column(KEY::timestamp)?.i64()?;
    if time.is_sorted_flag() == IsSorted::Ascending || time.null_count() != 0 {
        return Ok(());
    }
    let mut last = MicroSec::MIN;
    let ordered = time.downcast_iter().all(|chunk| {
        chunk.values().iter().all(|t| {
            let ordered = last <= *t;
            last = *t;
            ordered
        })
    });
    if ordered {
        let mut time = time.clone();
        time.set_sorted_flag(IsSorted::Ascending);
        df.with_column(time.into_column())?;
    }
    Ok(())
}

/// The rows from start_time to end_time (not included, 0 means open) of a frame that is marked as
/// ordered by time. None if it is not, or if a time is relative to the end.
fn slice_by_time(df: &DataFrame, start_time: MicroSec, end_time: MicroSec) -> Option<DataFrame> {
    let time = df.column(KEY::timestamp).ok()?.i64().ok()?;
    if start_time < 0 || end_time < 0 || time.is_sorted_flag() != IsSorted::Ascending || time.null_count() != 0 {
        return None;
    }
    let rows_before = |limit: MicroSec| {
        let mut rows = 0;
        for chunk in time.downcast_iter() {
            let found = chunk.values().partition_point(|t| *t < limit);
            rows += found;
            if found < chunk.len() {
                break;
            }
        }
        rows
    };
    let first = if start_time == 0 { 0 } else { rows_before(start_time) };
    let end = if end_time == 0 { time.len() } else { rows_before(end_time) };

    Some(df.slice(first as i64, end.saturating_sub(first)))
}

/// select df with lazy dataframe
pub fn select_df_lazy(df: &DataFrame, start_time: MicroSec, end_time: MicroSec) -> LazyFrame {
    log::debug!(
        "Select from {} -> {}",
        time_string(start_time),
        time_string(end_time)
    );

    if let Some(df) = slice_by_time(df, start_time, end_time) {
        return df.lazy();
    }

    let mut lazy_df = df.clone().lazy();

    if start_time == 0 && end_time == 0 {
        log::debug!("preserve select df");
        return lazy_df;
    }

    if 0 < start_time {
        lazy_df = lazy_df.filter(col(KEY::timestamp).gt_eq(start_time));
    }

    if start_time < 0 {
        let df_end = end_time_df(df);

        if let Some(df_end) = df_end {
            lazy_df = lazy_df.filter(col(KEY::timestamp).gt_eq(df_end + start_time));
        }
    }

    if 0 < end_time {
        lazy_df = lazy_df.filter(col(KEY::timestamp).lt(end_time));
    }

    if end_time < 0 {
        let df_end = end_time_df(df);

        if let Some(df_end) = df_end {
            lazy_df = lazy_df.filter(col(KEY::timestamp).lt(df_end + end_time));
        }
    }

    lazy_df
}

pub fn start_time_df(df: &DataFrame) -> Option<MicroSec> {
    df.column(KEY::timestamp).unwrap().i64().unwrap().min().map(|x| x as MicroSec)
}

pub fn end_time_df(df: &DataFrame) -> Option<MicroSec> {
    df.column(KEY::timestamp).unwrap().i64().unwrap().max().map(|x| x as MicroSec)
}

/// append df2 after df1
pub fn append_df(df1: &DataFrame, df2: &DataFrame) -> anyhow::Result<DataFrame> {
    if df1.shape().1 != df2.shape().1 {
        println!("shape mismatch df1={:?}, df2={:?}", df1.shape(), df2.shape());
        println!("{:?}", df1);
        println!("{:?}", df2);
    }

    let df = df1.vstack(df2)?;

    Ok(df)
}

/// merge 2 dataframe, if overlap df2 on df1, df1 will be trimmed(overwritten by df2)
pub fn merge_df(df1: &DataFrame, df2: &DataFrame) -> anyhow::Result<DataFrame> {
    log::debug!("merge df1={:?}  df2={:?}", df1.shape(), df2.shape());

    if df1.shape().0 == 0 {
        return Ok(df2.clone());
    }

    if df2.shape().0 == 0 {
        return Ok(df1.clone());
    }

    let df2_start_time = start_time_df(df2);
    if df2_start_time.is_none() {
        return Err(anyhow!("cannot find dataframe start timestamp {:?}", df2));
    }
    let df2_start_time = df2_start_time.unwrap();

    let df2_end_time = end_time_df(df2);
    if df2_end_time.is_none() {
        return Err(anyhow!("cannot find dataframe end timestamp {:?}", df2));
    }
    let df2_end_time = df2_end_time.unwrap();

    let df_before = select_df_lazy(df1, 0, df2_start_time).collect()?;
    let df = if df_before.shape().0 == 0 {
        df2.clone()
    } else {
        append_df(&df_before, df2)?
    };

    // df2 already holds its last timestamp. Keeping it from df1 too would count it twice.
    let df_after = select_df_lazy(df1, df2_end_time + 1, 0).collect()?;
    let df = if df_after.shape().0 == 0 {
        df
    } else {
        append_df(&df, &df_after)?
    };

    Ok(df)
}

pub fn ohlcv_df(
    df: &DataFrame,
    start_time: MicroSec,
    end_time: MicroSec,
    time_window: i64,
) -> anyhow::Result<DataFrame> {
    log::debug!(
        "ohlcv_df, from={} / to={}",
        time_string(start_time),
        time_string(end_time)
    );

    if df.shape().0 == 0 {
        log::debug!("empty ohlc");
        return Ok(make_empty_ohlcv());
    }

    let option = DynamicGroupOptions {
        index_column: KEY::timestamp.into(),
        every: Duration::new(SEC(time_window)), // グループ間隔
        period: Duration::new(SEC(time_window)), // データ取得の幅（グループ間隔と同じでOK)
        offset: Duration::parse("0m"),
        // truncate: true,                    // タイムスタンプを切り下げてまとめる。
        include_boundaries: false, // データの下限と上限を結果に含めるかどうか？(falseでOK)
        closed_window: ClosedWindow::Left, // t <=  x  < t+1       開始時間はWindowに含まれる。終了は含まれない(CloseWindow::Left)。
        // check_sorted: false,
        ..Default::default()
    };

    let df = select_df_lazy(df, start_time, end_time);

    let result = df
        .group_by_dynamic(col(KEY::timestamp), [], option)
        .agg([
            col(KEY::price).first().alias(KEY::open),
            col(KEY::price).max().alias(KEY::high),
            col(KEY::price).min().alias(KEY::low),
            col(KEY::price).last().alias(KEY::close),
            col(KEY::size).sum().alias(KEY::volume),
            col(KEY::price).count().alias(KEY::count),
        ])
        .sort(
            vec![(KEY::timestamp).to_string()],
            SortMultipleOptions {
                descending: vec![false],
                nulls_last: vec![false],
                maintain_order: true,
                multithreaded: true,
                limit: None,
            },
        )
        .collect();

    match result {
        Ok(dataframe) => Ok(dataframe),
        Err(e) => {
            log::error!("Polars error {}", e);
            println!("Polars error {}", e);
            Ok(make_empty_ohlcv())
        }
    }
}

pub fn ohlcvv_df(
    df: &DataFrame,
    start_time: MicroSec,
    end_time: MicroSec,
    time_window: i64,
) -> anyhow::Result<DataFrame> {
    log::debug!(
        "ohlcv_df, from={} / to={}",
        time_string(start_time),
        time_string(end_time)
    );

    if df.shape().0 == 0 {
        log::debug!("empty ohlcv");
        return Ok(make_empty_ohlcvv());
    }

    let option = DynamicGroupOptions {
        index_column: KEY::timestamp.into(),
        every: Duration::new(SEC(time_window)), // グループ間隔
        period: Duration::new(SEC(time_window)), // データ取得の幅（グループ間隔と同じでOK)
        offset: Duration::parse("0m"),
        // truncate: true,                    // タイムスタンプを切り下げてまとめる。
        include_boundaries: false, // データの下限と上限を結果に含めるかどうか？(falseでOK)
        closed_window: ClosedWindow::Left, // t <=  x  < t+1       開始時間はWindowに含まれる。終了は含まれない(CloseWindow::Left)。
        ..Default::default()
    };

    let df = select_df_lazy(df, start_time, end_time);

    let result = df
        .group_by_dynamic(col(KEY::timestamp), [col(KEY::order_side)], option)
        .agg([
            col(KEY::price).first().alias(KEY::open),
            col(KEY::price).max().alias(KEY::high),
            col(KEY::price).min().alias(KEY::low),
            col(KEY::price).last().alias(KEY::close),
            col(KEY::size).sum().alias(KEY::volume),
            col(KEY::price).count().alias(KEY::count),
            col(KEY::timestamp).min().alias(KEY::start_time),
            col(KEY::timestamp).max().alias(KEY::end_time),
        ])
        .sort(
            vec![KEY::timestamp.to_string()],
            SortMultipleOptions {
                descending: vec![false],
                nulls_last: vec![false],
                maintain_order: true,
                multithreaded: true,
                limit: None,
            },
        )
        .collect();

    match result {
        Ok(dataframe) => Ok(dataframe),
        Err(e) => {
            log::error!("Polars error {}", e);
            println!("Polars error {}", e);
            Ok(make_empty_ohlcvv())
        }
    }
}

/// The same bars as the query in `ohlcv_from_ohlcvv_df`, without the cost of a query. Strategies ask
/// for a few bars at every clock. None if a column is not as expected.
fn merge_bars(df: &DataFrame, time_window: i64) -> Option<DataFrame> {
    if time_window <= 0 {
        return None;
    }
    let mut df = df.clone();
    df.rechunk_mut();
    let time = |key: &str| df.column(key).ok()?.i64().ok()?.cont_slice().ok();
    let float = |key: &str| df.column(key).ok()?.f64().ok()?.cont_slice().ok();
    let (timestamp, first, last) = (time(KEY::timestamp)?, time(KEY::start_time)?, time(KEY::end_time)?);
    let (open, high, low, close) = (float(KEY::open)?, float(KEY::high)?, float(KEY::low)?, float(KEY::close)?);
    let volume = float(KEY::volume)?;
    let volumes = df.column(KEY::volume).ok()?.f64().ok()?;
    let count = df.column(KEY::count).ok()?.u32().ok()?.cont_slice().ok()?;

    let window = SEC(time_window);
    let mut bars: (Vec<MicroSec>, [Vec<f64>; 5], Vec<u32>) = Default::default();
    let mut from = 0;
    while from < timestamp.len() {
        let start = timestamp[from].div_euclid(window) * window;
        let rows = timestamp[from..].partition_point(|t| *t < start + window);
        let (mut a, mut z) = (from, from);
        let (mut top, mut bottom, mut trades) = (high[from], low[from], count[from]);
        for i in from + 1..from + rows {
            // On the same time the first row opens and the last row closes.
            if first[i] < first[a] {
                a = i;
            }
            if last[i] >= last[z] {
                z = i;
            }
            top = top.max(high[i]);
            bottom = bottom.min(low[i]);
            trades += count[i];
        }
        let size = match rows {
            1 => volume[from],
            2 => volume[from] + volume[from + 1],
            // The order of additions changes the last digit, so leave it to Polars.
            _ => volumes.slice(from as i64, rows).sum()?,
        };
        bars.0.push(start);
        for (values, value) in bars.1.iter_mut().zip([open[a], top, bottom, close[z], size]) {
            values.push(value);
        }
        bars.2.push(trades);
        from += rows;
    }

    let (timestamp, values, count) = bars;
    let mut timestamp = Int64Chunked::from_vec(KEY::timestamp.into(), timestamp);
    timestamp.set_sorted_flag(IsSorted::Ascending);
    let mut columns = vec![timestamp.into_column()];
    for (key, values) in [KEY::open, KEY::high, KEY::low, KEY::close, KEY::volume].into_iter().zip(values) {
        columns.push(Float64Chunked::from_vec(key.into(), values).into_column());
    }
    columns.push(UInt32Chunked::from_vec(KEY::count.into(), count).into_column());
    DataFrame::new_infer_height(columns).ok()
}

pub fn ohlcv_from_ohlcvv_df(
    df: &DataFrame,
    start_time: MicroSec,
    end_time: MicroSec,
    time_window: i64,
) -> anyhow::Result<DataFrame> {
    log::debug!(
        "ohlc {:?} -> {:?}",
        time_string(start_time),
        time_string(end_time)
    );

    if df.shape().0 == 0 {
        log::debug!("empty ohlc");
        return Ok(make_empty_ohlcv());
    }

    if let Some(bars) = slice_by_time(df, start_time, end_time).and_then(|df| merge_bars(&df, time_window)) {
        return Ok(bars);
    }

    let option = DynamicGroupOptions {
        index_column: KEY::timestamp.into(),
        every: Duration::new(SEC(time_window)), // グループ間隔
        period: Duration::new(SEC(time_window)), // データ取得の幅（グループ間隔と同じでOK)
        offset: Duration::parse("0m"),
        // truncate: true,                    // タイムスタンプを切り下げてまとめる。
        include_boundaries: false, // データの下限と上限を結果に含めるかどうか？(falseでOK)
        closed_window: ClosedWindow::Left, // t <=  x  < t+1       開始時間はWindowに含まれる。終了は含まれない(CloseWindow::Left)。
        ..Default::default()
    };

    let df = select_df_lazy(df, start_time, end_time);

    let result = df
        .group_by_dynamic(col(KEY::timestamp), [], option)
        .agg([
            col(KEY::open)
                .sort_by(
                    vec![col(KEY::start_time)],
                    SortMultipleOptions {
                        descending: vec![false],
                        nulls_last: vec![false],
                        multithreaded: true,
                        maintain_order: true,
                        limit: None,
                    },
                )
                .first()
                .alias(KEY::open),
            col(KEY::high).max().alias(KEY::high),
            col(KEY::low).min().alias(KEY::low),
            col(KEY::close)
                .sort_by(
                    vec![col(KEY::end_time)],
                    SortMultipleOptions {
                        descending: vec![false],
                        nulls_last: vec![false],
                        multithreaded: true,
                        maintain_order: true,
                        limit: None,
                    },
                )
                .last()
                .alias(KEY::close),
            col(KEY::volume).sum().alias(KEY::volume),
            col(KEY::count).sum().alias(KEY::count),
        ])
        .sort(
            vec![(KEY::timestamp).to_string()],
            SortMultipleOptions {
                descending: vec![false],
                nulls_last: vec![false],
                maintain_order: true,
                multithreaded: true,
                limit: None,
            },
        )
        .collect();

    match result {
        Ok(dataframe) => Ok(dataframe),
        Err(e) => {
            log::error!("Polars error {}", e);
            println!("Polars error {}", e);
            Ok(make_empty_ohlcv())
        }
    }
}

pub fn ohlcvv_from_ohlcvv_df(
    df: &DataFrame,
    start_time: MicroSec,
    end_time: MicroSec,
    time_window: i64,
) -> anyhow::Result<DataFrame> {
    log::debug!(
        "ohlc {:?} -> {:?}",
        time_string(start_time),
        time_string(end_time)
    );

    let option = DynamicGroupOptions {
        index_column: KEY::timestamp.into(),
        every: Duration::new(SEC(time_window)), // グループ間隔
        period: Duration::new(SEC(time_window)), // データ取得の幅（グループ間隔と同じでOK)
        offset: Duration::parse("0m"),
        // truncate: true,                    // タイムスタンプを切り下げてまとめる。
        include_boundaries: false, // データの下限と上限を結果に含めるかどうか？(falseでOK)
        closed_window: ClosedWindow::Left, // t <=  x  < t+1       開始時間はWindowに含まれる。終了は含まれない(CloseWindow::Left)。
        ..Default::default()
    };

    let df = select_df_lazy(df, start_time, end_time);

    let result = df
        .group_by_dynamic(col(KEY::timestamp), [col(KEY::order_side)], option)
        .agg([
            col(KEY::open).first().alias(KEY::open),
            col(KEY::high).max().alias(KEY::high),
            col(KEY::low).min().alias(KEY::low),
            col(KEY::close).last().alias(KEY::close),
            col(KEY::volume).sum().alias(KEY::volume),
            col(KEY::count).sum().alias(KEY::count),
            col(KEY::start_time).min().alias(KEY::start_time),
            col(KEY::end_time).max().alias(KEY::end_time),
        ])
        .sort(
            vec![(KEY::timestamp).to_string()],
            SortMultipleOptions {
                descending: vec![false],
                nulls_last: vec![false],
                maintain_order: true,
                multithreaded: true,
                limit: None,
            },
        )
        .collect();

    match result {
        Ok(dataframe) => Ok(dataframe),
        Err(e) => {
            log::error!("Polars error {}", e);
            println!("Polars error {}", e);
            Ok(make_empty_ohlcvv())
        }
    }
}

/// Calc Value At Price
/// group by unit price and order_side
pub fn vap_df(df: &DataFrame, start_time: MicroSec, end_time: MicroSec, size: i64) -> DataFrame {
    let floor_price = col(KEY::price);

    let floor_price = (floor_price.floor_div(size.into()) * size.into()).floor();
    let side = col(KEY::order_side);
    let (buy, sell) = match df.column(KEY::order_side).map(Column::dtype) {
        Ok(DataType::Boolean) => (lit(true), lit(false)),
        _ => (
            lit(OrderSide::Buy.to_string()),
            lit(OrderSide::Sell.to_string()),
        ),
    };

    select_df_lazy(df, start_time, end_time)
        .group_by([floor_price])
        .agg([
            col(KEY::size)
                .filter(side.clone().eq(buy))
                .sum()
                .alias(KEY::buy_volume),
            col(KEY::size)
                .filter(side.eq(sell))
                .sum()
                .alias(KEY::sell_volume),
        ])
        .with_column((col(KEY::buy_volume) + col(KEY::sell_volume)).alias(KEY::volume))
        .sort([KEY::price], SortMultipleOptions::default())
        .collect()
        .unwrap()
}

pub struct TradeBuffer {
    pub id: Vec<String>,
    pub time_stamp: Vec<MicroSec>,
    pub order_side: Vec<String>,
    pub price: Vec<f64>,
    pub size: Vec<f64>,
}

impl Default for TradeBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl TradeBuffer {
    pub fn new() -> Self {
        TradeBuffer {
            id: vec![],
            time_stamp: vec![],
            price: vec![],
            size: vec![],
            order_side: vec![],
        }
    }

    #[allow(unused)]
    pub fn clear(&mut self) {
        self.id.clear();
        self.time_stamp.clear();
        self.price.clear();
        self.size.clear();
        self.order_side.clear();
    }

    pub fn push(
        &mut self,
        timestamp: MicroSec,
        id: String,
        order_side: &OrderSide,
        price: f64,
        size: f64,
    ) {
        self.id.push(id);
        self.time_stamp.push(timestamp);
        self.order_side.push(order_side.to_string());
        self.price.push(price);
        self.size.push(size);
    }

    #[allow(unused)]
    pub fn push_trades(&mut self, trades: Vec<Trade>) {
        for trade in trades {
            self.push_trade(&trade);
        }
    }

    pub fn push_trade(&mut self, trade: &Trade) {
        self.id.push(trade.id.clone());
        self.time_stamp.push(trade.time);
        self.price.push(trade.price.to_f64().unwrap());
        self.size.push(trade.size.to_f64().unwrap());
        self.order_side.push(trade.order_side.to_string());
    }

    pub fn to_dataframe(&self) -> DataFrame {
        let id = Series::new(KEY::id.into(), self.id.to_vec());
        let time_stamp = Series::new(KEY::timestamp.into(), self.time_stamp.to_vec());
        let order_side = Series::new(KEY::order_side.into(), self.order_side.to_vec());
        let price = Series::new(KEY::price.into(), self.price.to_vec());
        let size = Series::new(KEY::size.into(), self.size.to_vec());

        

        DataFrame::new_infer_height(vec![time_stamp.into(), order_side.into(), price.into(), size.into(), id.into() ]).unwrap()
    }
}

pub fn make_empty_ohlcvv() -> DataFrame {
    let time = Series::new(KEY::timestamp.into(), Vec::<MicroSec>::new());
    let order_side = Series::new(KEY::order_side.into(), Vec::<String>::new());
    let open = Series::new(KEY::open.into(), Vec::<f64>::new());
    let high = Series::new(KEY::high.into(), Vec::<f64>::new());
    let low = Series::new(KEY::low.into(), Vec::<f64>::new());
    let close = Series::new(KEY::close.into(), Vec::<f64>::new());
    let vol = Series::new(KEY::volume.into(), Vec::<f64>::new());
    let count = Series::new(KEY::count.into(), Vec::<i64>::new());
    let start_time = Series::new(KEY::start_time.into(), Vec::<MicroSec>::new());
    let end_time = Series::new(KEY::end_time.into(), Vec::<MicroSec>::new());

    

    DataFrame::new_infer_height(vec![
        time.into(), order_side.into(), open.into(), high.into(), low.into(), close.into(), vol.into(), count.into(), start_time.into(), end_time.into(),
    ])
    .unwrap()
}

pub fn make_empty_ohlcv() -> DataFrame {
    let time = Series::new(KEY::timestamp.into(), Vec::<MicroSec>::new());
    let open = Series::new(KEY::open.into(), Vec::<f64>::new());
    let high = Series::new(KEY::high.into(), Vec::<f64>::new());
    let low = Series::new(KEY::low.into(), Vec::<f64>::new());
    let close = Series::new(KEY::close.into(), Vec::<f64>::new());
    let vol = Series::new(KEY::volume.into(), Vec::<f64>::new());
    let count = Series::new(KEY::count.into(), Vec::<i64>::new());

    

    DataFrame::new_infer_height(vec![time.into(), open.into(), high.into(), low.into(), close.into(), vol.into(), count.into()]).unwrap()
}

pub trait AsDynamicGroupOptions {
    fn as_dynamic_group_options(&self) -> &DynamicGroupOptions;
}

impl AsDynamicGroupOptions for DynamicGroupOptions {
    fn as_dynamic_group_options(&self) -> &DynamicGroupOptions {
        self
    }
}

pub fn convert_timems_to_datetime(df: &mut DataFrame) -> anyhow::Result<()> {
    let time = df.column(KEY::timestamp)?.i64()?.clone();
    let date_time = time.into_datetime(TimeUnit::Microseconds, None);
    df.with_column(date_time.into_column())?;

    Ok(())
}

use ::zip::ZipArchive;
use polars::prelude::*;
use rust_decimal::prelude::ToPrimitive;

#[cfg(test)]
mod test_df {
    use super::*;
    use crate::common::{init_debug_log, DAYS};

    /// Trades in the order of time, several at the same time, with sizes whose sum depends on the
    /// order of additions, and with minutes without trades.
    fn many_trades() -> DataFrame {
        let mut seed = 7_u64;
        let mut random = |n: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) % n
        };
        let mut time = DAYS(20_000);
        let (mut times, mut sides, mut prices, mut sizes) = (vec![], vec![], vec![], vec![]);
        for _ in 0..20_000 {
            time += [0, 0, 1, 900_000, 20_000_000, 200_000_000][random(6) as usize];
            times.push(time);
            sides.push(["Buy", "Sell"][random(2) as usize]);
            prices.push(100.0 + random(1000) as f64 / 7.0);
            sizes.push(random(100_000) as f64 / 3_333.0);
        }
        df![KEY::timestamp => times, KEY::order_side => sides, KEY::price => prices, KEY::size => sizes].unwrap()
    }

    #[test]
    fn bars_do_not_depend_on_the_mark() -> anyhow::Result<()> {
        // An unmarked frame takes the Polars query.
        let slow_bars = ohlcvv_df(&many_trades(), 0, 0, 60)?;
        let mut slow_bars = slow_bars;
        let time = slow_bars.column(KEY::timestamp)?.i64()?.clone();
        let mut time = Int64Chunked::from_vec(KEY::timestamp.into(), time.into_no_null_iter().collect());
        time.set_sorted_flag(IsSorted::Not);
        slow_bars.with_column(time.into_column())?;
        // Two chunks, as after an update of the cache.
        let middle = slow_bars.height() as i64 / 2;
        let mut bars = slow_bars.slice(0, middle as usize).vstack(&slow_bars.slice(middle, usize::MAX))?;
        mark_time_order(&mut bars)?;
        assert!(slice_by_time(&slow_bars, 0, 0).is_none());
        assert!(slice_by_time(&bars, 0, 0).is_some());

        let (first, last) = (start_time_df(&bars).unwrap(), end_time_df(&bars).unwrap());
        for window in [60, 120, 300, 3600, 86_400, 7 * 86_400] {
            for (start, end) in [
                (0, 0), (first, last), (first + 1, last - 1), (first + DAYS(3), first + DAYS(4) + 17), (0, first + DAYS(1)),
                (last, 0), (last + DAYS(1), last + DAYS(2)), (last, first), (-DAYS(1), 0),
            ] {
                let slow = ohlcv_from_ohlcvv_df(&slow_bars, start, end, window)?;
                let fast = ohlcv_from_ohlcvv_df(&bars, start, end, window)?;
                assert_eq!(slow.schema(), fast.schema());
                assert!(slow.equals(&fast), "{window} {start} {end}: {slow} {fast}");
                assert!(select_df_lazy(&slow_bars, start, end).collect()?
                    .equals(&select_df_lazy(&bars, start, end).collect()?));
            }
        }
        Ok(())
    }

    #[test]
    fn unordered_trades_are_not_marked() -> anyhow::Result<()> {
        let mut trades = df![KEY::timestamp => [3_i64, 1, 2], KEY::price => [1.0, 2.0, 3.0]]?;
        mark_time_order(&mut trades)?;
        assert!(slice_by_time(&trades, 1, 3).is_none());
        assert_eq!(select_df_lazy(&trades, 1, 3).collect()?.height(), 2);
        Ok(())
    }

    #[test]
    fn test_vap_by_side() -> anyhow::Result<()> {
        for sides in [
            Series::new(KEY::order_side.into(), ["Sell", "Buy", "Buy"]),
            Series::new(KEY::order_side.into(), [false, true, true]),
        ] {
            let mut trades = df![
                KEY::price => [21.0, 12.0, 23.0],
                KEY::size => [3.0, 4.0, 5.0]
            ]?;
            trades.with_column(sides.into_column())?;
            let result = vap_df(&trades, 0, 0, 10);
            for (key, expected) in [
                (KEY::price, [10.0, 20.0]),
                (KEY::buy_volume, [4.0, 5.0]),
                (KEY::sell_volume, [0.0, 3.0]),
                (KEY::volume, [4.0, 8.0]),
            ] {
                assert_eq!(
                    result
                        .column(key)?
                        .f64()?
                        .into_no_null_iter()
                        .collect::<Vec<_>>(),
                    expected
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_merge_and_append_df() -> anyhow::Result<()> {
        init_debug_log();

        let df1 = df![
            KEY::timestamp => [1_i64, 2, 3, 4, 5],
            "value" => [11, 12, 13, 14, 15]
        ]?;

        let df2 = df![
            KEY::timestamp => [5_i64, 6],
            "value" => [25, 26]
        ]?;

        let merged_df = df![
            KEY::timestamp => [1_i64, 2, 3, 4, 5, 6],
            "value" => [11, 12, 13, 14, 25, 26]
        ]?;

        let df = merge_df(&df1, &df2)?;
        log::debug!("{:?}", df);
        assert_eq!(df, merged_df);

        let empty_df = select_df_lazy(&df1, 100, 101).collect()?;
        log::debug!("{:?}", empty_df);

        let df = merge_df(&empty_df, &df2)?;
        assert_eq!(df, df2);

        let df = merge_df(&df1, &empty_df)?;
        assert_eq!(df, df1);

        assert_eq!(
            merge_df(
                &df![
                    KEY::timestamp => [1_i64, 2],
                    "value" => [11, 12]
                ]?,
                &df![
                    KEY::timestamp => [5_i64, 6],
                    "value" => [25, 26]
                ]?,
            )?,
            df![
                KEY::timestamp => [1_i64,2,5,6],
                "value" => [11, 12, 25,26]
            ]?
        );

        assert_eq!(
            append_df(
                &df![
                    KEY::timestamp => [1_i64, 2],
                    "value" => [11, 12]
                ]?,
                &df![
                    KEY::timestamp => [2_i64, 3],
                    "value" => [25, 26]
                ]?,
            )?,
            df![
                KEY::timestamp => [1_i64,2,2,3],
                "value" => [11, 12, 25,26]
            ]?
        );

        Ok(())
    }

    #[test]
    fn test_simple_dynamic_group() {
        let option = DynamicGroupOptions {
            every: Duration::new(DAYS(1)),
            index_column: "date".into(),
            // check_sorted: true,
            start_by: StartBy::DataPoint,
            period: Duration::new(DAYS(1)), // データ取得の幅（グループ間隔と同じでOK)
            offset: Duration::parse("0m"),
            // truncate: true,                    // タイムスタンプを切り下げてまとめる。
            include_boundaries: false, // データの下限と上限を結果に含めるかどうか？(falseでOK)
            closed_window: ClosedWindow::Left, // t <=  x  < t+1       開始時間はWindowに含まれる。終了は含まれない(CloseWindow::Left)。

            ..Default::default()
        };

        // Make example of lazy group by
        let df = df!(
            "date" => [DAYS(100), DAYS(100), DAYS(101), DAYS(101), DAYS(102),DAYS(103)],
            "category" => ["A", "B", "A", "B", "A", "B"],
            "value" => [1, 2, 3, 4, 5, 6]
        )
        .unwrap();

        println!("{:?}", df);

        let groupby = df
            .lazy()
            .group_by_dynamic(
                col("date"),
                //[col("category")],
                [],
                option,
            )
            .agg([
                col("value").mean().alias("mean"),
                col("value").sum().alias("sum"),
            ])
            .sort(
                vec!["date".to_string()],
                SortMultipleOptions {
                    descending: vec![false],
                    nulls_last: vec![false],
                    multithreaded: true,
                    maintain_order: false,
                    limit: None,
                },
            )
            .collect()
            .unwrap();

        println!("{:?}", groupby);
        let df = make_empty_ohlcv();
        assert_eq!(df.height(), 0);
        assert_eq!(df.width(), 7);
    }

    fn make_ohlcv_df() -> DataFrame {
        let df = df!(
            KEY::order_side => &[false, true, false, true],
            KEY::timestamp => &[DAYS(1), DAYS(2), DAYS(3), DAYS(3)],
            KEY::open => &[1.0, 2.0, 3.0, 4.0],
            KEY::high => &[1.0, 2.0, 3.0, 4.0],
            KEY::low => &[1.0, 2.0, 3.0, 4.0],
            KEY::close => &[1.0, 2.0, 3.0, 4.0],
            KEY::volume => &[1.0, 2.0, 3.0, 4.0],
            KEY::count => &[1, 2, 3, 4],
            KEY::start_time => &[DAYS(1), DAYS(2), DAYS(3), DAYS(3)],
            KEY::end_time => &[DAYS(2), DAYS(3), DAYS(4), DAYS(4)]
        );

        df
            .unwrap()
            .sort(
                [KEY::timestamp],
                SortMultipleOptions {
                    descending: vec![false],
                    nulls_last: vec![false],
                    multithreaded: true,
                    maintain_order: true,
                    limit: None,
                },
            )
            .unwrap()
    }

    #[test]
    fn test_make_ohlcv() {
        let ohlc = make_ohlcv_df();

        println!("{:?}", ohlc);
        assert_eq!(ohlc.shape().0, 4);
        assert_eq!(ohlc.shape().1, 10);
    }

    #[test]
    fn test_make_ohlcvv_from_ohclv() -> anyhow::Result<()> {
        let ohlcv = make_ohlcv_df();

        let ohlcv2 = ohlcvv_from_ohlcvv_df(&ohlcv, 0, 0, 10)?;
        println!("{:?}", ohlcv2);

        assert_eq!(ohlcv, ohlcv2);

        Ok(())
    }

    #[test]
    fn test_make_ohlcv_from_ohclv() -> anyhow::Result<()> {
        let ohlcv = make_ohlcv_df();

        let ohlcv2 = ohlcv_from_ohlcvv_df(&ohlcv, 0, 0, 10)?;
        println!("{:?}", ohlcv2);

        assert_eq!(ohlcv2.shape().0, 3);
        assert_eq!(ohlcv2.shape().1, 7);

        Ok(())
    }

    #[test]
    fn test_make_empty_ohlcv() {
        let r = make_empty_ohlcvv();

        println!("{:?}", r);
        assert_eq!(r.shape(), (0, 10));
    }

    #[test]
    fn test_make_empty_ohlc() {
        let r = make_empty_ohlcv();

        println!("{:?}", r);
        assert_eq!(r.shape(), (0, 7));
    }

    #[test]
    fn test_make_ohlcv_from_empty_ohlcv() -> anyhow::Result<()> {
        let r = make_empty_ohlcvv();
        let r2 = ohlcvv_df(&r, 0, 0, 10)?;
        println!("{:?}", r2);
        assert_eq!(r2.shape(), (0, 10));

        Ok(())
    }

    #[test]
    fn test_make_ohlc_from_empty_ohlcv() -> anyhow::Result<()> {
        let r = make_empty_ohlcvv();
        let r2 = ohlcv_df(&r, 0, 0, 10)?;
        println!("{:?}", r2);
        assert_eq!(r2.shape(), (0, 7));

        Ok(())
    }

    #[test]
    fn test_make_ohlcv_from_ohlcv_empty_ohlcv() -> anyhow::Result<()> {
        let r = make_empty_ohlcvv();
        println!("{:?}", r);
        let r2 = ohlcvv_df(&r, 0, 0, 10)?;
        println!("{:?}", r2);
        let r3 = ohlcv_from_ohlcvv_df(&r2, 0, 0, 10);
        println!("{:?}", r3);

        Ok(())
    }

    #[test]
    fn test_make_ohlcv_datetime() {
        use polars::datatypes::TimeUnit;

        let time = Series::new(KEY::timestamp.into(), Vec::<MicroSec>::new());

        let t64 = time.i64().unwrap().clone();
        let date_time = t64.into_datetime(TimeUnit::Microseconds, None);

        let t = Series::new("time".into(), date_time);
        let open = Series::new(KEY::open.into(), Vec::<f64>::new());
        let high = Series::new(KEY::high.into(), Vec::<f64>::new());
        let low = Series::new(KEY::low.into(), Vec::<f64>::new());
        let close = Series::new(KEY::close.into(), Vec::<f64>::new());
        let vol = Series::new(KEY::volume.into(), Vec::<f64>::new());
        let count = Series::new(KEY::count.into(), Vec::<f64>::new());

        let df = DataFrame::new_infer_height(vec![t.into(), open.into(), high.into(), low.into(), close.into(), vol.into(), count.into()]).unwrap();

        println!("{:?}", df);
    }

    #[test]
    fn test_convert_ohlc_datetime() -> anyhow::Result<()> {
        let mut df = make_empty_ohlcv();

        println!("{:?}", df);

        convert_timems_to_datetime(&mut df)?;

        println!("{:?}", df);

        Ok(())
    }

    #[test]
    fn test_ohlcv() {
        let mut trade_buffer = TradeBuffer::new();

        for i in 0..1000000 {
            trade_buffer.push(
                i * 1_00,
                "id-1".to_string(),
                &OrderSide::Buy,
                (i * 2) as f64,
                (i * 3) as f64,
            );
        }

        let df = trade_buffer.to_dataframe();

        println!("{:}", df);

        let mut ohlcv = ohlcv_df(&df, 123, 0, 10).unwrap();

        println!("{:?}", ohlcv);

        let _ = convert_timems_to_datetime(&mut ohlcv);

        println!("{:?}", ohlcv);
    }

    #[test]
    fn test_ohlcvv() {
        let mut trade_buffer = TradeBuffer::new();

        for i in 0..1000000 {
            trade_buffer.push(
                i * 1_00,
                "id2".to_string(),
                &OrderSide::Sell,
                (i * 2) as f64,
                (i * 3) as f64,
            );
        }

        let df = trade_buffer.to_dataframe();

        println!("{:}", df);

        let mut ohlcv = ohlcvv_df(&df, 123, 0, 10).unwrap();

        println!("{:?}", ohlcv);

        let _ = convert_timems_to_datetime(&mut ohlcv);

        println!("{:?}", ohlcv);
    }
}
