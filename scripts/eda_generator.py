import pandas as pd
import os
import sys
import seaborn as sns
import matplotlib.pyplot as plt

sys.path.append("/opt/airflow")
from scripts.pathutil import get_target_dir


def top_items(e_event, output_file_path):

    # --- Plot 1: Top Viewed Items ---
    top_viewed_items = (
        e_event[e_event["event"] == "view"]["itemid"].value_counts().head(10)
    )

    if not top_viewed_items.empty:
        fig, ax = plt.subplots(figsize=(10, 6))

        sns.barplot(
            x=top_viewed_items.index.astype(str), y=top_viewed_items.values, ax=ax
        )

        ax.set_title("Top 10 Viewed Items")
        ax.set_xlabel("Item ID")
        ax.set_ylabel("Number of Views")

        # Save the specific figure object
        fig.savefig(f"{output_file_path}/top_10_viewed.png")
        plt.close(fig)
    else:
        print("No 'view' events found for this date.")

    # --- Plot 2: Top Sold Items ---
    top_sold_items = (
        e_event[e_event["event"] == "transaction"]["itemid"].value_counts().head(10)
    )

    if not top_sold_items.empty:
        fig, ax = plt.subplots(figsize=(10, 6))
        sns.barplot(x=top_sold_items.index.astype(str), y=top_sold_items.values, ax=ax)
        ax.set_title("Top 10 Sold Items")
        ax.set_xlabel("Item ID")
        ax.set_ylabel("Number of Transactions")

        fig.savefig(f"{output_file_path}/top_10_sold.png")
        plt.close(fig)
    else:
        print("No 'transaction' events found for this date.")


def most_active_users(e_event, output_file_path):
    # Top 10 most active users
    top_active_users = e_event["visitorid"].value_counts().head(10)
    plt.figure(figsize=(10, 6))
    sns.barplot(x=top_active_users.index, y=top_active_users.values)
    plt.title("Top 10 Most active USers")
    plt.xlabel("User Id")
    plt.ylabel("Number of events")
    plt.savefig(f"{output_file_path}/top_10_active_users.png")
    plt.close()


def events_over_time(e_event, output_file_path):
    e_event["event_datetime"] = pd.to_datetime(e_event["timestamp"], unit="ms")
    events_daily = e_event.resample("D", on="event_datetime").count()
    plt.figure(figsize=(12, 6))
    events_daily["event"].plot()
    plt.title("Events Over Time")
    plt.xlabel("Date")
    plt.ylabel("Number of Events")
    plt.savefig(f"{output_file_path}/events_over_time.png")
    plt.close()


def unique_visitor_for_events(e_event, output_file_path):
    totalcases = e_event.shape[0]
    sns.set_style("whitegrid")

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(20, 8))
    sns.histplot(x="event", data=e_event, bins=3, ax=ax1)
    ax1.set_ylabel("Number of Events (Unit: million)")
    ax1.set_title("Distribution by Event Type")
    for x, counts in zip(
        e_event["event"].unique().tolist(), e_event["event"].value_counts().tolist()
    ):
        text = str(round((counts / totalcases) * 100, 2)) + "%"
        ax1.text(x, counts, text, fontsize=12)

    # unique number of visitors by event

    events = e_event["event"].unique().tolist()
    unique_num = []
    ratios = []
    for event in events:
        uni_visit = len(e_event["visitorid"][e_event["event"] == event].unique())
        unique_num.append(uni_visit)
        ratios.append(uni_visit / len(set(e_event["visitorid"])))

    sns.barplot(x=events, y=unique_num, ax=ax2)
    ratio_p = [str(round(r * 100, 2)) + "%" for r in ratios]
    for e, c, r in zip(range(3), unique_num, ratio_p):
        ax2.text(e, c, r, fontsize=12)

    ax2.set_title("Unique Number of Visitors")
    plt.savefig(f"{output_file_path}/event_distribution.png")
    plt.close()


def top_categories_transactions(merged_events, output_file_path):
    top_categories = (
        merged_events[merged_events["event"] == "transaction"]["parentid"]
        .value_counts()
        .head(10)
    )
    if not top_categories.empty:
        plt.figure(figsize=(10, 6))
        sns.barplot(x=top_categories.index, y=top_categories.values)
        plt.title("Top 10 Categories by Transactions")
        plt.xlabel("Category ID")
        plt.ylabel("Number of Transactions")
        plt.savefig(f"{output_file_path}/top_categories_transaction.png")
        plt.close()
    else:
        print("No data available for Top Categories by Views")


def top_categories_views(merged_events, output_file_path):
    top_categories_views = (
        merged_events[merged_events["event"] == "view"]["parentid"]
        .value_counts()
        .head(10)
    )

    if not top_categories_views.empty:
        plt.figure(figsize=(10, 6))
        sns.barplot(x=top_categories_views.index, y=top_categories_views.values)
        plt.title("Top 10 Categories by Views")
        plt.xlabel("Category ID")
        plt.ylabel("Number of Views")
        plt.savefig(f"{output_file_path}/top_categories_views.png")
        plt.close()
    else:
        print("No data available for Top Categories by Views")


def plot_activity_heatmap(df, output_path):
    df["dt"] = pd.to_datetime(df["timestamp"], unit="ms")
    df["hour"] = df["dt"].dt.hour
    df["day_of_week"] = df["dt"].dt.day_name()

    # 2. Define the categorical bins
    # Night: 0-6, Morning: 6-12, Afternoon: 12-18, Evening: 18-24
    bins = [0, 6, 12, 18, 24]
    labels = ["Night", "Morning", "Afternoon", "Evening"]
    df["time_of_day"] = pd.cut(df["hour"], bins=bins, labels=labels, right=False)

    # 3. Create Pivot Table
    pivot = df.pivot_table(
        index="day_of_week", columns="time_of_day", values="visitorid", aggfunc="count"
    )

    # 4. Reorder for logical flow
    days_order = [
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
        "Sunday",
    ]
    times_order = [
        "Morning",
        "Afternoon",
        "Evening",
        "Night",
    ]  # Reordered for better visual flow
    pivot = pivot.reindex(index=days_order, columns=times_order)

    # 5. Generate the Plot
    fig, ax = plt.subplots(figsize=(12, 7))
    sns.heatmap(pivot, annot=True, fmt="g", cmap="YlGnBu", ax=ax)
    ax.set_title("User Activity Heatmap: Day of Week vs Time of Day")
    ax.set_xlabel("Time of Day")
    ax.set_ylabel("Day of the Week")

    # 6. Save as versioned artifact
    fig.savefig(f"{output_path}/activity_heatmap.png")
    plt.close(fig)


def enrich_events_with_categories(df_events, df_items, df_category):
    """
    Links raw events to item properties and then to the category tree.
    Standardizes IDs to prevent pipeline crashes.
    """

    item_to_cat = (
        df_items[df_items["property"] == "categoryid"]
        .assign(
            itemid=lambda x: x["itemid"].astype(str),
            value=lambda x: pd.to_numeric(x["value"], errors="coerce"),
        )
        .dropna(subset=["value"])
        .astype({"value": "int64"})  # Standardize to integer for join performance
    )

    enriched_df = (
        df_events.assign(itemid=lambda x: x["itemid"].astype(str))
        .merge(item_to_cat[["itemid", "value"]], on="itemid", how="left")
        .dropna(subset=["value"])  # Keep only events where we know the category
        .astype({"value": "int64"})
        .merge(
            df_category.assign(categoryid=lambda x: x["categoryid"].astype("int64")),
            left_on="value",
            right_on="categoryid",
            how="left",
        )
    )

    return enriched_df


def perform_eda(base_path: str, output_dir: str, execution_date: any):
    input_path_events = (
        f"{get_target_dir(f"{base_path}/cleaned","api",execution_date)}/events.csv"
    )
    output_file_path = f"{output_dir}/ingestion/{execution_date}/eda"

    os.makedirs(output_file_path, exist_ok=True)
    df_events = pd.read_csv(input_path_events)
    top_items(df_events, output_file_path)
    most_active_users(df_events, output_file_path)
    unique_visitor_for_events(df_events, output_file_path)
    events_over_time(df_events, output_file_path)

    df_category = pd.read_csv(
        f"{get_target_dir(f"{base_path}/cleaned","batch",execution_date)}/category_tree.csv"
    )
    df_items = pd.read_csv(
        f"{get_target_dir(f"{base_path}/cleaned","batch",execution_date)}/item_properties.csv"
    )

    merged_events = enrich_events_with_categories(df_events, df_items, df_category)

    top_categories_views(merged_events, output_file_path)
    top_categories_transactions(merged_events, output_file_path)
    plot_activity_heatmap(merged_events, output_file_path)
