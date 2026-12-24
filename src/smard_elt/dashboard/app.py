import altair as alt
import httpx
import pandas as pd
import streamlit as st

from smard_elt.dashboard.api_client import DashboardApiClient

GENERATION_COLUMNS = [
    ("photovoltaics_mwh", "Photovoltaics"),
    ("wind_onshore_mwh", "Wind Onshore"),
    ("wind_offshore_mwh", "Wind Offshore"),
    ("biomass_mwh", "Biomass"),
    ("hydropower_mwh", "Hydropower"),
    ("natural_gas_mwh", "Natural Gas"),
    ("hard_coal_mwh", "Hard Coal"),
    ("brown_coal_mwh", "Brown Coal"),
]

FAILURE_TYPE_OPTIONS = [
    "All",
    "null_value",
    "out_of_range",
    "non_finite",
    "invalid_metadata",
    "other",
]


def _render_overview_kpis(overview: dict[str, object]) -> None:
    col1, col2, col3, col4 = st.columns(4)

    latest_share = overview.get("latest_renewable_share_pct")
    avg_share = overview.get("avg_24h_renewable_share_pct")
    share_delta = (
        f"{float(latest_share) - float(avg_share):+.1f} pp vs 24h avg"
        if latest_share is not None and avg_share is not None
        else None
    )
    col1.metric(
        "Renewable Share",
        f"{float(latest_share):.1f}%" if latest_share is not None else "N/A",
        delta=share_delta,
    )

    latest_price = overview.get("latest_price_eur_mwh")
    avg_price = overview.get("avg_24h_price_eur_mwh")
    price_delta = (
        f"{float(latest_price) - float(avg_price):+.1f} €/MWh vs 24h avg"
        if latest_price is not None and avg_price is not None
        else None
    )
    col2.metric(
        "Day-Ahead Spot Price",
        f"{float(latest_price):.2f} €/MWh" if latest_price is not None else "N/A",
        delta=price_delta,
        delta_color="inverse",
    )

    neg_hours = int(overview.get("negative_price_hours_24h") or 0)
    col3.metric("Negative Price Hours (24h)", f"{neg_hours}")

    run_status = str(overview.get("latest_run_status") or "unknown").upper()
    quarantined_7d = int(overview.get("quarantined_records_7d") or 0)
    col4.metric(
        "Latest Pipeline Run",
        run_status,
        delta=f"{quarantined_7d} quarantined (7d)",
        delta_color="off",
    )


def _render_energy_tab(hourly_rows: list[dict], daily_rows: list[dict]) -> None:
    if not hourly_rows:
        st.info("No hourly energy mix records found yet. Run the ELT pipeline first.")
        return

    df_hourly = pd.DataFrame(hourly_rows)
    df_hourly["timestamp_utc"] = pd.to_datetime(df_hourly["timestamp_utc"])

    st.subheader("Hourly Generation Mix (MWh)")
    rename_map = dict(GENERATION_COLUMNS)
    mix_long = df_hourly[["timestamp_utc", *rename_map.keys()]].melt(
        id_vars="timestamp_utc",
        var_name="source",
        value_name="generation_mwh",
    )
    mix_long["source"] = mix_long["source"].map(rename_map)

    area_chart = (
        alt.Chart(mix_long)
        .mark_area()
        .encode(
            x=alt.X("timestamp_utc:T", title="Timestamp (UTC)"),
            y=alt.Y("generation_mwh:Q", title="Generation (MWh)", stack="zero"),
            color=alt.Color("source:N", title="Source"),
            tooltip=["timestamp_utc:T", "source:N", alt.Tooltip("generation_mwh:Q", format=",.1f")],
        )
        .properties(height=360)
    )
    st.altair_chart(area_chart, use_container_width=True)

    left, right = st.columns(2)
    with left:
        st.subheader("Day-Ahead Spot Price (€/MWh)")
        price_base = alt.Chart(df_hourly).encode(
            x=alt.X("timestamp_utc:T", title="Timestamp (UTC)")
        )
        price_line = price_base.mark_line(color="#1f77b4").encode(
            y=alt.Y("day_ahead_price_eur_mwh:Q", title="€/MWh"),
            tooltip=[
                "timestamp_utc:T",
                alt.Tooltip("day_ahead_price_eur_mwh:Q", title="Price", format=".2f"),
                alt.Tooltip("rolling_24h_avg_price_eur_mwh:Q", title="24h Avg", format=".2f"),
            ],
        )
        rolling_line = price_base.mark_line(color="#ff7f0e", strokeDash=[4, 4]).encode(
            y="rolling_24h_avg_price_eur_mwh:Q"
        )
        zero_rule = (
            alt.Chart(pd.DataFrame({"y": [0]}))
            .mark_rule(color="#d62728", strokeDash=[2, 2])
            .encode(y="y:Q")
        )
        st.altair_chart(
            (price_line + rolling_line + zero_rule).properties(height=280),
            use_container_width=True,
        )

    with right:
        st.subheader("Renewable Share (%)")
        share_base = alt.Chart(df_hourly).encode(
            x=alt.X("timestamp_utc:T", title="Timestamp (UTC)")
        )
        share_line = share_base.mark_line(color="#2ca02c").encode(
            y=alt.Y("renewable_share_pct:Q", title="Share (%)", scale=alt.Scale(domain=[0, 100])),
            tooltip=[
                "timestamp_utc:T",
                alt.Tooltip("renewable_share_pct:Q", title="Renewable %", format=".1f"),
                alt.Tooltip("rolling_24h_renewable_share_pct:Q", title="24h Avg %", format=".1f"),
            ],
        )
        share_roll = share_base.mark_line(color="#17becf", strokeDash=[4, 4]).encode(
            y="rolling_24h_renewable_share_pct:Q"
        )
        st.altair_chart((share_line + share_roll).properties(height=280), use_container_width=True)

    st.subheader("Daily Energy Summary")
    if daily_rows:
        st.dataframe(pd.DataFrame(daily_rows), use_container_width=True, hide_index=True)
    else:
        st.info("No daily summary rows available yet.")


def _render_quality_tab(
    quality_rows: list[dict],
    runs_rows: list[dict],
    quarantine_rows: list[dict],
) -> None:
    st.subheader("Daily Pipeline Quality Metrics")
    if quality_rows:
        df_q = pd.DataFrame(quality_rows)
        df_q["run_date_utc"] = pd.to_datetime(df_q["run_date_utc"])
        q_chart = (
            alt.Chart(df_q)
            .mark_bar(color="#e45756")
            .encode(
                x=alt.X("run_date_utc:T", title="Run Date (UTC)"),
                y=alt.Y("quarantine_rate_pct:Q", title="Quarantine Rate (%)"),
                tooltip=[
                    "run_date_utc:T",
                    "records_extracted:Q",
                    "records_valid:Q",
                    "records_quarantined:Q",
                    alt.Tooltip("quarantine_rate_pct:Q", format=".2f"),
                ],
            )
            .properties(height=260)
        )
        st.altair_chart(q_chart, use_container_width=True)
        st.dataframe(df_q, use_container_width=True, hide_index=True)
    else:
        st.info("No daily data quality metrics available yet.")

    st.subheader("Recent Ingestion Runs")
    if runs_rows:
        st.dataframe(pd.DataFrame(runs_rows), use_container_width=True, hide_index=True)
    else:
        st.info("No ingestion runs recorded yet.")

    st.subheader("Quarantined Records")
    if quarantine_rows:
        st.dataframe(pd.DataFrame(quarantine_rows), use_container_width=True, hide_index=True)
    else:
        st.success("No quarantined records match the selected filter.")


def main() -> None:
    """Render the Streamlit SMARD ELT & Data Quality Monitor."""
    st.set_page_config(
        page_title="SMARD ELT & Data Quality Monitor",
        page_icon="⚡",
        layout="wide",
    )
    st.title("SMARD ELT Pipeline & Data Quality Monitor")
    st.caption(
        "German electricity generation mix, DE-LU day-ahead spot prices, "
        "and Pandera data quality observability backed by read-only PostgreSQL marts."
    )

    with st.sidebar:
        st.header("Controls")
        hourly_limit = st.slider(
            "Hours to display", min_value=24, max_value=336, value=168, step=24
        )
        daily_limit = st.slider(
            "Daily lookback (days)", min_value=7, max_value=90, value=30, step=7
        )
        selected_failure = st.selectbox("Quarantine failure type", FAILURE_TYPE_OPTIONS)
        if st.button("Refresh data", use_container_width=True):
            st.rerun()

    failure_filter = None if selected_failure == "All" else selected_failure

    try:
        with DashboardApiClient() as client:
            overview = client.get_overview()
            hourly_rows = client.get_hourly_energy(limit=hourly_limit)
            daily_rows = client.get_daily_energy(limit=daily_limit)
            quality_rows = client.get_quality_daily(limit=daily_limit)
            runs_rows = client.get_ingestion_runs(limit=20)
            quarantine_rows = client.get_quarantine_records(limit=50, failure_type=failure_filter)
    except httpx.HTTPError as exc:
        st.error(
            f"Unable to reach the SMARD analytics API ({exc}). "
            "Verify the `api` and `postgres` services are running and retry."
        )
        return

    _render_overview_kpis(overview)
    st.divider()

    energy_tab, quality_tab = st.tabs(["Energy Mix & Spot Prices", "Data Quality & Quarantine"])
    with energy_tab:
        _render_energy_tab(hourly_rows, daily_rows)
    with quality_tab:
        _render_quality_tab(quality_rows, runs_rows, quarantine_rows)


if __name__ == "__main__":
    main()
