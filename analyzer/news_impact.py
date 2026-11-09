"""Event study of market reaction to news headlines.

For each (news, instrument) pair the module measures, on a 1-second mid-price path, the return,
volatility-normalised move (z-score), max favourable / adverse excursion, volume and spread regime
change and aggressor flow (CVD) over several horizons after the event. Events are then classified
into reaction types (continuation, reversal / "pump and dump", delayed drift, no reaction) and
aggregated with t-tests and exact sign tests to check whether a news type yields a repeatable drift.

Two anchors are supported: ``pub`` (RSS publication time, measures the market's reaction) and
``seen`` (first time the collector stored the headline, measures what a live system could trade).
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Optional, Sequence

import polars as pl

from analyzer.config import duration_ms, fmt_ms
from analyzer.loader import MarketDataLoader, NoDataError, TimeRange, ts_to_time
from analyzer.stats import mean_test


@dataclass(frozen=True)
class EventStudyConfig:
    horizons: tuple[str, ...] = ("5m", "15m", "1h", "4h")
    anchor: str = "pub"
    step: str = "1s"
    pre_window: str = "1h"
    pre_drift: str = "15m"
    entry_tolerance: str = "30s"
    min_coverage: float = 0.7
    early_horizon: str = "15m"
    late_horizon: str = "4h"
    reaction_z: float = 1.5
    min_events: int = 8
    alpha: float = 0.05
    impacts: Optional[tuple[str, ...]] = None
    sentiments: Optional[tuple[str, ...]] = None
    scopes: tuple[str, ...] = ("DIRECT", "MARKET")

    def __post_init__(self) -> None:
        if self.anchor not in ("pub", "seen"):
            raise ValueError("anchor must be 'pub' or 'seen'")
        if self.early_horizon not in self.horizons or self.late_horizon not in self.horizons:
            raise ValueError("early_horizon and late_horizon must be listed in horizons")


@dataclass
class EventStudyResult:
    config: EventStudyConfig
    events: pl.DataFrame
    reactions: pl.DataFrame
    summary: pl.DataFrame
    reaction_mix: pl.DataFrame
    car: pl.DataFrame
    skipped: pl.DataFrame
    notes: list[str] = field(default_factory=list)

    def to_text(self) -> str:
        lines = [
            f"NEWS EVENT STUDY | anchor={self.config.anchor} | horizons={','.join(self.config.horizons)}",
            f"events analysed: {self.events.height} | skipped (no market data): {self.skipped.height}",
        ]
        lines.extend(f"note: {n}" for n in self.notes)
        with pl.Config(tbl_rows=60, tbl_cols=-1, tbl_width_chars=220, fmt_str_lengths=60, float_precision=2):
            if self.events.height:
                lines.append("\nPER-EVENT REACTION")
                lines.append(
                    str(
                        self.events.select(
                            "instId", "time", "sentiment", "impact", "scope", "reaction", "pattern",
                            "ret_early_bps", "z_early", "ret_late_bps", "z_late", "pre_drift_bps", "title",
                        )
                    )
                )
            if self.summary.height:
                lines.append("\nSTATISTICAL SUMMARY (metric = signed_ret_bps for BULLISH/BEARISH, ret_bps for NEUTRAL)")
                lines.append(
                    str(
                        self.summary.select(
                            "instId", "sentiment", "horizon", "n", "mean", "median", "t_stat", "p_value",
                            "hit_rate", "sign_p", "mean_abs_z", "vol_ratio", "spread_ratio", "verdict",
                        )
                    )
                )
            if self.reaction_mix.height:
                lines.append("\nREACTION TYPE MIX")
                lines.append(str(self.reaction_mix))
        return "\n".join(lines)


class NewsImpactAnalyzer:
    def __init__(self, loader: MarketDataLoader, config: EventStudyConfig = EventStudyConfig()) -> None:
        self.loader = loader
        self.cfg = config
        self.step_ms = duration_ms(config.step)
        self.pre_ms = duration_ms(config.pre_window)
        self.drift_ms = duration_ms(config.pre_drift)
        self.tol_ms = duration_ms(config.entry_tolerance)
        self.horizons_ms = {h: duration_ms(h) for h in config.horizons}

    def select_events(self, inst_id: str, tr: Optional[TimeRange]) -> pl.DataFrame:
        news = self.loader.news(tr, symbol=inst_id)
        if news.is_empty():
            return news
        cfg = self.cfg
        if cfg.impacts:
            news = news.filter(pl.col("impact").is_in(list(cfg.impacts)))
        if cfg.sentiments:
            news = news.filter(pl.col("sentiment").is_in(list(cfg.sentiments)))
        news = news.filter(pl.col("scope").is_in(list(cfg.scopes)))
        t0 = pl.col("event_ts") if cfg.anchor == "pub" else pl.col("seen_ts")
        return news.with_columns(
            t0.alias("t0"),
            pl.lit(inst_id).alias("instId"),
            (pl.lit(inst_id + "|") + pl.col("news_id")).alias("event_id"),
        ).select(
            "event_id", "instId", "news_id", "t0", "event_ts", "seen_ts", "discovery_lag_s",
            "direction", "sentiment", "impact", "scope", "source", "title", "link",
        )

    def _window(self, events: pl.DataFrame, inst_id: str) -> pl.DataFrame:
        max_h = max(self.horizons_ms.values())
        span = TimeRange(int(events["t0"].min()) - self.pre_ms - self.step_ms, int(events["t0"].max()) + max_h + self.step_ms)
        try:
            prices = self.loader.price_series(inst_id, span, self.cfg.step)
        except NoDataError:
            return pl.DataFrame()
        if prices.is_empty():
            return pl.DataFrame()
        step = self.step_ms
        return (
            events.lazy()
            .select("event_id", "t0")
            .join_where(
                prices.lazy(),
                pl.col("bar_ts") >= pl.col("t0") - self.pre_ms - step,
                pl.col("bar_ts") < pl.col("t0") + max_h,
            )
            .with_columns((pl.col("bar_ts") + step - pl.col("t0")).alias("known"))
            .sort("event_id", "bar_ts")
            .with_columns(
                pl.when(pl.col("bar_ts").diff().over("event_id") == step)
                .then((pl.col("mid") / pl.col("mid").shift(1).over("event_id")).log())
                .otherwise(None)
                .alias("log_ret")
            )
            .collect()
        )

    def _baseline(self, window: pl.DataFrame) -> pl.DataFrame:
        pre = (pl.col("known") <= 0) & (pl.col("known") > -self.pre_ms)
        at_t0 = pl.col("known") <= 0
        drift_anchor = pl.col("known") <= -self.drift_ms
        step_s = self.step_ms / 1000
        return (
            window.group_by("event_id")
            .agg(
                pl.col("mid").filter(at_t0).last().alias("p0"),
                pl.col("known").filter(at_t0).max().alias("p0_known"),
                pl.col("mid").filter(drift_anchor).last().alias("p_drift"),
                pl.col("known").filter(drift_anchor).max().alias("p_drift_known"),
                (pl.col("log_ret").filter(pre).std() * 1e4).alias("sigma_bps"),
                (pl.col("volume").filter(pre).sum() / (pre.sum() * step_s)).alias("pre_volume_rate"),
                pl.col("spread_bps").filter(pre).mean().alias("pre_spread_bps"),
                (pre.sum() * self.step_ms / self.pre_ms).alias("pre_coverage"),
            )
            .with_columns(
                pl.when(pl.col("p0_known") >= -self.tol_ms).then(pl.col("p0")).otherwise(None).alias("p0"),
                pl.when(pl.col("p_drift_known") >= -self.drift_ms - self.tol_ms)
                .then((pl.col("p0") / pl.col("p_drift") - 1) * 1e4)
                .otherwise(None)
                .alias("pre_drift_bps"),
            )
            .drop("p_drift", "p_drift_known")
        )

    def _horizon_metrics(self, window: pl.DataFrame) -> pl.DataFrame:
        frames = []
        step_s = self.step_ms / 1000
        for name, h in self.horizons_ms.items():
            post = (pl.col("known") > 0) & (pl.col("known") <= h)
            upto = pl.col("known") <= h
            frames.append(
                window.group_by("event_id")
                .agg(
                    pl.col("mid").filter(upto).last().alias("p_h"),
                    pl.col("known").filter(upto).max().alias("p_h_known"),
                    pl.col("hi").filter(post).max().alias("hi"),
                    pl.col("lo").filter(post).min().alias("lo"),
                    pl.col("volume").filter(post).sum().alias("volume"),
                    pl.col("delta").filter(post).sum().alias("delta"),
                    pl.col("spread_bps").filter(post).mean().alias("spread_bps"),
                    pl.col("spread_bps").filter(post).max().alias("spread_bps_max"),
                    post.sum().alias("n_post"),
                )
                .with_columns(
                    pl.lit(name).alias("horizon"),
                    pl.lit(h, pl.Int64).alias("horizon_ms"),
                    (pl.col("n_post") * self.step_ms / h).clip(upper_bound=1.0).alias("coverage"),
                    (pl.col("volume") / (pl.col("n_post") * step_s)).alias("post_volume_rate"),
                )
            )
        return pl.concat(frames)

    def _derive(self, events: pl.DataFrame, base: pl.DataFrame, metrics: pl.DataFrame) -> pl.DataFrame:
        cfg = self.cfg
        direction = pl.col("direction").cast(pl.Float64)
        ret = (pl.col("p_h") / pl.col("p0") - 1) * 1e4
        up = (pl.col("hi") / pl.col("p0") - 1) * 1e4
        down = (pl.col("lo") / pl.col("p0") - 1) * 1e4
        steps = pl.col("horizon_ms") / self.step_ms
        valid = (
            pl.col("p0").is_not_null()
            & pl.col("p_h").is_not_null()
            & (pl.col("horizon_ms") - pl.col("p_h_known") <= self.tol_ms)
            & (pl.col("coverage") >= cfg.min_coverage)
        )
        return (
            metrics.join(base, on="event_id", how="left")
            .join(events.select("event_id", "instId", "direction", "sentiment", "impact", "scope", "source"), on="event_id")
            .with_columns(ret.alias("ret_bps"), up.alias("up_bps"), down.alias("down_bps"), valid.alias("valid"))
            .with_columns(
                (pl.col("ret_bps") / (pl.col("sigma_bps") * steps.sqrt())).alias("z"),
                pl.when(pl.col("direction") != 0).then(pl.col("ret_bps") * direction).otherwise(None).alias("signed_ret_bps"),
                pl.when(pl.col("direction") > 0).then(pl.col("up_bps"))
                .when(pl.col("direction") < 0).then(-pl.col("down_bps"))
                .otherwise(None)
                .alias("mfe_bps"),
                pl.when(pl.col("direction") > 0).then(pl.col("down_bps"))
                .when(pl.col("direction") < 0).then(-pl.col("up_bps"))
                .otherwise(None)
                .alias("mae_bps"),
                (pl.col("post_volume_rate") / pl.col("pre_volume_rate")).alias("vol_ratio"),
                (pl.col("spread_bps") / pl.col("pre_spread_bps")).alias("spread_ratio"),
                (pl.col("delta") / pl.col("volume")).alias("delta_ratio"),
            )
            .with_columns(
                ((pl.col("delta").sign() == pl.col("ret_bps").sign()) & (pl.col("ret_bps") != 0)).alias("cvd_confirms"),
            )
            .sort("event_id", "horizon_ms")
        )

    def _classify(self, events: pl.DataFrame, reactions: pl.DataFrame) -> pl.DataFrame:
        k = self.cfg.reaction_z

        def pick(horizon: str, suffix: str) -> pl.DataFrame:
            return reactions.filter((pl.col("horizon") == horizon) & pl.col("valid")).select(
                "event_id",
                pl.col("ret_bps").alias(f"ret_{suffix}_bps"),
                pl.col("z").alias(f"z_{suffix}"),
            )

        out = events.join(pick(self.cfg.early_horizon, "early"), on="event_id", how="left").join(
            pick(self.cfg.late_horizon, "late"), on="event_id", how="left"
        )
        re, rl = pl.col("ret_early_bps"), pl.col("ret_late_bps")
        ze, zl = pl.col("z_early").abs(), pl.col("z_late").abs()
        same_sign = re.sign() == rl.sign()
        reaction = (
            pl.when(re.is_null()).then(pl.lit("NO_DATA"))
            .when(rl.is_null()).then(pl.when(ze >= k).then(pl.lit("EARLY_ONLY")).otherwise(pl.lit("INCOMPLETE")))
            .when((ze < k) & (zl < k)).then(pl.lit("NO_REACTION"))
            .when((ze < k) & (zl >= k)).then(pl.lit("DELAYED_DRIFT"))
            .when(same_sign & (rl.abs() >= re.abs())).then(pl.lit("CONTINUATION"))
            .when(~same_sign | (rl.abs() < 0.5 * re.abs())).then(pl.lit("REVERSAL"))
            .otherwise(pl.lit("PARTIAL_FADE"))
        )
        aligned = re.sign() == pl.col("direction").cast(pl.Float64)
        pattern = (
            pl.when(pl.col("direction") == 0).then(pl.lit("NEUTRAL_NEWS"))
            .when(pl.col("reaction") == "REVERSAL")
            .then(
                pl.when(aligned & (pl.col("direction") > 0)).then(pl.lit("PUMP_AND_DUMP"))
                .when(aligned & (pl.col("direction") < 0)).then(pl.lit("DUMP_AND_RECOVER"))
                .otherwise(pl.lit("CONTRARIAN_SPIKE_FADED"))
            )
            .when(pl.col("reaction").is_in(["CONTINUATION", "DELAYED_DRIFT", "EARLY_ONLY"]))
            .then(
                pl.when((pl.coalesce(rl, re).sign()) == pl.col("direction").cast(pl.Float64))
                .then(pl.lit("DRIFT_WITH_NEWS"))
                .otherwise(pl.lit("DRIFT_AGAINST_NEWS"))
            )
            .otherwise(pl.col("reaction"))
        )
        return out.with_columns(reaction.alias("reaction")).with_columns(pattern.alias("pattern"))

    def _summary(self, reactions: pl.DataFrame) -> pl.DataFrame:
        cfg = self.cfg
        rows = []
        valid = reactions.filter(pl.col("valid"))
        if valid.is_empty():
            return pl.DataFrame()
        for (inst, sentiment, horizon, horizon_ms), grp in valid.group_by(
            ["instId", "sentiment", "horizon", "horizon_ms"], maintain_order=True
        ):
            directional = sentiment in ("BULLISH", "BEARISH")
            metric = "signed_ret_bps" if directional else "ret_bps"
            test = mean_test(grp[metric].to_list())
            abs_z = grp["z"].abs().mean()
            if test.n < cfg.min_events:
                verdict = "INSUFFICIENT_N"
            elif math.isfinite(test.p_value) and test.p_value < cfg.alpha:
                if directional:
                    verdict = "DRIFT_WITH_SENTIMENT" if test.mean > 0 else "MOVE_AGAINST_SENTIMENT"
                else:
                    verdict = "SIGNIFICANT_DRIFT_UP" if test.mean > 0 else "SIGNIFICANT_DRIFT_DOWN"
            elif abs_z is not None and abs_z >= cfg.reaction_z:
                verdict = "VOLATILITY_ONLY"
            else:
                verdict = "NOT_SIGNIFICANT"
            rows.append(
                {
                    "instId": inst,
                    "sentiment": sentiment,
                    "horizon": horizon,
                    "horizon_ms": horizon_ms,
                    "metric": metric,
                    "n": test.n,
                    "mean": test.mean,
                    "median": test.median,
                    "std": test.std,
                    "t_stat": test.t_stat,
                    "p_value": test.p_value,
                    "hit_rate": test.hit_rate,
                    "sign_p": test.sign_p,
                    "mean_abs_ret": grp["ret_bps"].abs().mean(),
                    "mean_abs_z": abs_z,
                    "vol_ratio": grp["vol_ratio"].median(),
                    "spread_ratio": grp["spread_ratio"].median(),
                    "delta_ratio": grp["delta_ratio"].mean(),
                    "cvd_confirm_rate": grp["cvd_confirms"].mean(),
                    "verdict": verdict,
                }
            )
        return pl.DataFrame(rows).sort("instId", "sentiment", "horizon_ms")

    def _car(self, window: pl.DataFrame, events: pl.DataFrame, base: pl.DataFrame) -> pl.DataFrame:
        """Average cumulative return path per minute relative to the event, by sentiment."""
        minute = 60_000
        path = (
            window.filter(pl.col("known") > -self.pre_ms)
            .with_columns(((pl.col("known") - 1) // minute + 1).alias("rel_min"))
            .group_by("event_id", "rel_min")
            .agg(pl.col("mid").last())
            .join(base.select("event_id", "p0").drop_nulls(), on="event_id")
            .join(events.select("event_id", "instId", "sentiment", "direction"), on="event_id")
            .with_columns(((pl.col("mid") / pl.col("p0") - 1) * 1e4).alias("car_bps"))
            .with_columns(
                pl.when(pl.col("direction") != 0).then(pl.col("car_bps") * pl.col("direction")).otherwise(pl.col("car_bps")).alias("signed_car_bps")
            )
        )
        return (
            path.group_by("instId", "sentiment", "rel_min")
            .agg(
                pl.col("car_bps").mean().alias("mean_car_bps"),
                pl.col("signed_car_bps").mean().alias("mean_signed_car_bps"),
                pl.col("signed_car_bps").median().alias("median_signed_car_bps"),
                pl.len().alias("n"),
            )
            .sort("instId", "sentiment", "rel_min")
        )

    def run(self, inst_ids: Sequence[str], tr: Optional[TimeRange] = None) -> EventStudyResult:
        all_events, all_reactions, all_car, skipped = [], [], [], []
        for inst in inst_ids:
            events = self.select_events(inst, tr)
            if events.is_empty():
                continue
            window = self._window(events, inst)
            if window.is_empty():
                skipped.append(events.with_columns(pl.lit("no_market_data").alias("skip_reason")))
                continue
            base = self._baseline(window)
            covered = base.filter(pl.col("p0").is_not_null())["event_id"]
            missing = events.filter(~pl.col("event_id").is_in(covered.implode()))
            if missing.height:
                skipped.append(missing.with_columns(pl.lit("no_price_at_t0").alias("skip_reason")))
            events = events.filter(pl.col("event_id").is_in(covered.implode()))
            if events.is_empty():
                continue
            window = window.filter(pl.col("event_id").is_in(covered.implode()))
            reactions = self._derive(events, base, self._horizon_metrics(window))
            classified = self._classify(events.join(base, on="event_id", how="left"), reactions)
            all_events.append(classified)
            all_reactions.append(reactions)
            all_car.append(self._car(window, events, base))

        events_df = pl.concat(all_events, how="diagonal_relaxed").sort("t0") if all_events else pl.DataFrame()
        if events_df.height:
            events_df = events_df.with_columns(ts_to_time("t0"))
        reactions_df = pl.concat(all_reactions, how="diagonal_relaxed") if all_reactions else pl.DataFrame()
        skipped_df = pl.concat(skipped, how="diagonal_relaxed") if skipped else pl.DataFrame()
        summary = self._summary(reactions_df) if reactions_df.height else pl.DataFrame()
        mix = (
            events_df.group_by("instId", "sentiment", "pattern")
            .agg(pl.len().alias("n"))
            .with_columns((pl.col("n") / pl.col("n").sum().over("instId", "sentiment")).round(3).alias("share"))
            .sort("instId", "sentiment", "n", descending=[False, False, True])
            if events_df.height
            else pl.DataFrame()
        )
        notes = []
        if events_df.height:
            lag = events_df["discovery_lag_s"].median()
            notes.append(
                f"median discovery lag (seen - published) = {lag / 60:.1f} min; anchor '{self.cfg.anchor}' "
                + ("measures market reaction, not tradable edge" if self.cfg.anchor == "pub" else "is the tradable entry time")
            )
            notes.append(f"window {fmt_ms(int(events_df['t0'].min()))} .. {fmt_ms(int(events_df['t0'].max()))}")
        return EventStudyResult(
            config=self.cfg,
            events=events_df,
            reactions=reactions_df,
            summary=summary,
            reaction_mix=mix,
            car=pl.concat(all_car, how="diagonal_relaxed") if all_car else pl.DataFrame(),
            skipped=skipped_df,
            notes=notes,
        )
