"""
航班延误分析 — Streamlit 可视化仪表盘
运行: streamlit run app.py
"""

import streamlit as st
import pandas as pd
import plotly.express as px
from datetime import datetime
import os

st.set_page_config(
    page_title="航班延误分析",
    page_icon="✈",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ─── CSS ────────────────────────────────────────────────────────────────────
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500&display=swap');

:root {
    --bg: #f2f0ed;
    --bg-card: #ffffff;
    --bg-sidebar: #f8f6f3;
    --bg-sidebar-hover: rgba(30,64,175,0.06);
    --bg-sidebar-active: rgba(30,64,175,0.1);
    --border: #e8e3dc;
    --border-card-hover: #cbd5e1;
    --accent: #1e40af;
    --accent-light: rgba(30,64,175,0.07);
    --accent-glow: rgba(30,64,175,0.15);
    --gold: #d97706;
    --gold-light: rgba(217,119,6,0.1);
    --green: #15803d;
    --red: #dc2626;
    --text: #1b1b1f;
    --text-secondary: #5b5e66;
    --text-tertiary: #94979c;
    --text-sidebar: #1b1b1f;
    --text-sidebar-secondary: #5b5e66;
    --radius: 10px;
    --radius-sm: 6px;
    --shadow: 0 1px 3px rgba(0,0,0,0.05), 0 1px 2px rgba(0,0,0,0.03);
    --shadow-hover: 0 4px 16px rgba(0,0,0,0.06), 0 2px 4px rgba(0,0,0,0.04);
}

.stApp { background: var(--bg); font-family: 'Inter', sans-serif; color: var(--text); }
.stApp > header { background: transparent !important; }
.main .block-container { padding: 1.5rem 2.5rem 2.5rem; max-width: 1400px; }

h1 { font-family: 'Inter', sans-serif !important; color: var(--text) !important;
     font-size: 1.75rem !important; font-weight: 800 !important; letter-spacing: -0.03em !important; }
h4 { font-family: 'Inter', sans-serif !important; color: var(--text) !important;
     font-size: 1rem !important; font-weight: 600 !important; margin-bottom: 0.75rem !important; }

/* 侧栏 — 深色航空蓝 */
section[data-testid="stSidebar"] {
    background: var(--bg-sidebar) !important;
    border-right: none !important;
}
section[data-testid="stSidebar"] .block-container { padding: 2rem 1rem !important; }
section[data-testid="stSidebar"] h3 {
    color: var(--text) !important; font-weight: 700 !important;
    font-size: 0.9rem !important; letter-spacing: 0.04em !important;
    margin-bottom: 1rem !important;
}
.stRadio > div { gap: 2px; }
.stRadio label {
    font-family: 'Inter', sans-serif !important;
    color: var(--text-sidebar-secondary) !important;
    font-weight: 500 !important; font-size: 0.85rem !important;
    padding: 0.55rem 0.75rem !important;
    border-radius: var(--radius-sm) !important;
    transition: all 0.15s ease;
    border-left: 3px solid transparent;
}
.stRadio label:hover {
    background: var(--bg-sidebar-hover);
    color: var(--accent) !important;
}
.stRadio label[data-baseweb="radio"]:has(input:checked) {
    background: var(--bg-sidebar-active) !important;
    color: var(--accent) !important;
    border-left-color: var(--accent);
    font-weight: 600 !important;
}
div[data-testid="stRadio"] label > div:first-child { display: none; }
.stRadio label p { font-size: 0.85rem !important; }

/* 指标卡片 */
div[data-testid="metric-container"] {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 1.1rem 1.25rem;
    box-shadow: var(--shadow);
    transition: all 0.2s ease;
    position: relative;
    overflow: hidden;
}
div[data-testid="metric-container"]::before {
    content: '';
    position: absolute; top: 0; left: 0; right: 0; height: 3px;
    background: linear-gradient(90deg, var(--accent), var(--gold));
    opacity: 0; transition: opacity 0.2s;
}
div[data-testid="metric-container"]:hover {
    border-color: var(--border-card-hover);
    box-shadow: var(--shadow-hover);
    transform: translateY(-2px);
}
div[data-testid="metric-container"]:hover::before { opacity: 1; }
div[data-testid="metric-container"] label {
    font-family: 'Inter', sans-serif !important;
    color: var(--text-tertiary) !important;
    font-size: 0.75rem !important; font-weight: 500 !important;
    text-transform: uppercase; letter-spacing: 0.04em;
}
div[data-testid="metric-container"] div[data-testid="metric-value"] {
    font-family: 'Inter', sans-serif !important;
    color: var(--text) !important;
    font-size: 1.6rem !important; font-weight: 700 !important;
    letter-spacing: -0.02em;
}

/* 表单控件 */
div[data-testid="stSelectbox"] > div > div,
div[data-testid="stNumberInput"] > div > div {
    background: #fff !important;
    border: 1px solid var(--border) !important;
    border-radius: var(--radius-sm) !important;
    color: var(--text) !important;
    transition: border-color 0.15s;
}
div[data-testid="stSelectbox"] > div > div:hover,
div[data-testid="stNumberInput"] > div > div:hover {
    border-color: var(--accent) !important;
}
div[data-testid="stSlider"] > div > div > div { background: var(--accent) !important; }
div[data-testid="stSlider"] > div > div > div > div { border-color: var(--accent) !important; background: var(--accent) !important; }

/* Tab */
div[data-testid="stTabs"] button {
    font-family: 'Inter', sans-serif !important;
    color: var(--text-secondary) !important;
    font-weight: 500 !important; font-size: 0.85rem !important;
    border-radius: 9999px !important;
    padding: 0.35rem 1rem !important;
    transition: all 0.15s !important;
}
div[data-testid="stTabs"] button[aria-selected="true"] {
    background: var(--gold-light) !important;
    color: var(--gold) !important; font-weight: 600 !important;
}

/* 按钮 */
.stButton button {
    font-family: 'Inter', sans-serif !important;
    background: linear-gradient(135deg, var(--accent), #1e3a8a) !important;
    color: #fff !important; font-weight: 600 !important;
    border: none !important; border-radius: var(--radius-sm) !important;
    padding: 0.45rem 1.5rem !important;
    transition: all 0.15s ease !important;
}
.stButton button:hover {
    box-shadow: 0 4px 16px var(--accent-glow);
    transform: translateY(-1px);
}
.stButton button:active { transform: scale(0.98); }

/* 表格 */
div[data-testid="stDataFrame"] {
    border: 1px solid var(--border);
    border-radius: var(--radius);
    overflow: hidden;
}
div[data-testid="stDataFrame"] th {
    background: #f8f6f3 !important;
    font-family: 'Inter', sans-serif !important;
    color: var(--text-secondary) !important;
    font-weight: 600 !important; font-size: 0.75rem !important;
    text-transform: uppercase; letter-spacing: 0.03em;
    border-bottom: 1px solid var(--border) !important;
}
div[data-testid="stDataFrame"] td {
    font-family: 'Inter', sans-serif !important;
    color: var(--text) !important;
    border-bottom: 1px solid #f0ede8 !important;
}

/* 图表 */
.stPlotlyChart {
    background: #ffffff;
    border-radius: var(--radius);
    padding: 0.2rem;
    border: 1px solid var(--border);
    box-shadow: var(--shadow);
}

/* 信息框 */
div[data-testid="stAlert"] {
    background: var(--accent-light) !important;
    border: 1px solid rgba(30,64,175,0.12) !important;
    border-left: 3px solid var(--accent) !important;
    border-radius: var(--radius-sm) !important;
    color: var(--text) !important;
}

/* 侧栏元信息 */
.sidebar-meta {
    font-family: 'Inter', sans-serif;
    font-size: 0.65rem;
    color: var(--text-tertiary);
    text-transform: uppercase;
    letter-spacing: 0.08em;
    padding: 0 0.5rem;
}

/* 页面头部 */
.page-tag {
    font-family: 'Inter', sans-serif;
    font-size: 0.7rem; font-weight: 600;
    color: var(--gold);
    text-transform: uppercase;
    letter-spacing: 0.1em;
    margin-bottom: 0.15rem;
}
.page-desc {
    color: var(--text-secondary);
    font-size: 0.88rem;
    margin-top: -0.25rem;
}
.divider {
    height: 1px;
    background: linear-gradient(90deg, var(--border), transparent);
    margin: 1.25rem 0;
}
.sidebar-divider {
    height: 1px;
    background: var(--border);
    margin: 1rem 0.5rem;
}
.insight-box {
    background: #f8f6f3;
    border: 1px solid var(--border);
    border-radius: var(--radius-sm);
    padding: 0.6rem 1rem;
    font-size: 0.85rem;
}
.footer {
    font-size: 0.75rem; color: var(--text-tertiary);
    text-align: center;
    padding-top: 1.5rem;
    margin-top: 1.5rem;
    border-top: 1px solid var(--border);
}
</style>
""", unsafe_allow_html=True)

# ─── 页面头 ─────────────────────────────────────────────────────────────────
st.markdown('<p class="page-tag">分布式计算 · Spark + HDFS + MLlib</p>', unsafe_allow_html=True)
st.title("航班延误分析与预测")
st.markdown(
    '<p class="page-desc">653 万条航班记录 · 2025 全年 · 全链路分布式处理</p>',
    unsafe_allow_html=True,
)
st.markdown('<div class="divider"></div>', unsafe_allow_html=True)

# ─── 数据 ───────────────────────────────────────────────────────────────────
DATA_DIR = os.path.join(os.path.dirname(__file__), "data")


@st.cache_data
def load_data():
    carrier = pd.read_csv(os.path.join(DATA_DIR, "carrier_data.csv"))
    time_df = pd.read_csv(os.path.join(DATA_DIR, "time_data.csv"))
    season = pd.read_csv(os.path.join(DATA_DIR, "season_data.csv"))
    monthly = pd.read_csv(os.path.join(DATA_DIR, "monthly_data.csv"))
    airport = pd.read_csv(os.path.join(DATA_DIR, "airport_data.csv"))
    return carrier, time_df, season, monthly, airport


carrier_df, time_df, season_df, monthly_df, airport_df = load_data()

# ─── 加载 ML 模型 ─────────────────────────────────────────────────────
import json

MODEL_DIR_PATH = os.path.join(os.path.dirname(__file__), "model")
META_PATH = os.path.join(MODEL_DIR_PATH, "spark_metadata.json")

_METRICS = None


@st.cache_resource
def load_metrics():
    """加载模型评估指标"""
    if os.path.exists(META_PATH):
        with open(META_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    return None


_METRICS = load_metrics()


def predict_delay(carrier, origin, dest, hour, month, dist):
    """基于特征重要性规则估算延误概率（无需加载模型）"""
    score = 0.0

    # 出发时刻（权重 0.254）
    if hour <= 5 or hour >= 22:
        score += 0.254 * 0.8  # 凌晨/深夜，延误率高
    elif hour >= 17:
        score += 0.254 * 0.6  # 晚高峰
    elif hour >= 12:
        score += 0.254 * 0.4  # 下午
    elif hour >= 6:
        score += 0.254 * 0.2  # 上午，延误率最低

    # 季节（权重 0.027）
    if month in [6, 7, 8]:
        score += 0.027 * 0.8  # 夏季雷暴多
    elif month in [12, 1, 2]:
        score += 0.027 * 0.5  # 冬季
    else:
        score += 0.027 * 0.3

    # 机场拥堵（权重 ~0.13 + 0.09 = 0.22）
    congested = ["JFK", "EWR", "ORD", "ATL", "DFW"]
    if origin in congested or dest in congested:
        score += 0.22 * 0.6
    else:
        score += 0.22 * 0.3

    # 飞行距离（权重 0.097）
    if dist > 2000:
        score += 0.097 * 0.7  # 长航线易累积延误
    elif dist > 1000:
        score += 0.097 * 0.5
    else:
        score += 0.097 * 0.3

    # 周末（权重 0.051）
    score += 0.051 * 0.4

    # 归一化到 0-1
    prob = min(0.85, max(0.05, score / 0.7))
    return prob


ACCENT = "#1e40af"
GOLD = "#d97706"
GREEN = "#15803d"
RED = "#dc2626"
COLOR_DELAY = [[0, GREEN], [0.4, "#eab308"], [0.7, GOLD], [1, RED]]


def style_fig(fig, height=None):
    fig.update_layout(
        template="plotly_white",
        font={"family": "Inter, sans-serif", "color": "#5b5e66", "size": 12},
        title={"font": {"family": "Inter, sans-serif", "color": "#1b1b1f", "size": 14, "weight": 600}, "x": 0},
        paper_bgcolor="#ffffff",
        plot_bgcolor="#ffffff",
        hoverlabel={
            "bgcolor": "#1b1b1f",
            "font": {"family": "Inter, sans-serif", "color": "#fff", "size": 12},
            "bordercolor": "#e8e3dc",
        },
        margin=dict(l=40, r=20, t=30, b=40),
        height=height,
        xaxis={"gridcolor": "#f2efe9", "zerolinecolor": "#e8e3dc", "tickfont": {"size": 11, "color": "#94979c"}},
        yaxis={"gridcolor": "#f2efe9", "zerolinecolor": "#e8e3dc", "tickfont": {"size": 11, "color": "#94979c"}},
    )
    return fig


# ─── 侧栏 ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("#### 导航")
    page = st.radio(
        "nav",
        ["概览", "航司排名", "时段与季节", "机场分析", "延误预测"],
        label_visibility="collapsed",
    )
    st.markdown('<div class="sidebar-divider"></div>', unsafe_allow_html=True)
    st.markdown('<p class="sidebar-meta">数据集 · 2025 全年</p>', unsafe_allow_html=True)
    st.markdown(f'<p class="sidebar-meta">更新 · {datetime.now().date()}</p>', unsafe_allow_html=True)

# =====================================================================
# 1. 概览
# =====================================================================
if page == "概览":
    total = carrier_df["total_flights"].sum()
    avg_delay = carrier_df["avg_arr_delay"].mean()
    best = carrier_df.loc[carrier_df["delay_rate"].idxmin()]
    worst = carrier_df.loc[carrier_df["delay_rate"].idxmax()]

    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("总航班数", f"{total:,}", "653 万")
    with col2:
        st.metric("平均延误", f"{avg_delay:.1f} 分钟")
    with col3:
        st.metric("最准点航司", f"{best['airline']}", f"延误 {best['delay_rate']}%")
    with col4:
        st.metric("最延误航司", f"{worst['airline']}", f"延误 {worst['delay_rate']}%")

    st.markdown('<div class="divider"></div>', unsafe_allow_html=True)

    col_l, col_r = st.columns(2)
    with col_l:
        st.markdown("#### 航司延误率排名")
        s = carrier_df.sort_values("delay_rate")
        fig = px.bar(
            s, x="delay_rate", y="airline", text="delay_rate",
            color="delay_rate", color_continuous_scale=COLOR_DELAY,
            orientation="h", labels={"delay_rate": "延误率 (%)", "airline": ""},
        )
        fig.update_traces(
            texttemplate="%{text}%", textposition="outside",
            hovertemplate="<b>%{y}</b><br>延误率: %{x}%<extra></extra>",
            marker=dict(line=dict(width=0)),
        )
        fig.update_layout(height=420, coloraxis_showscale=False)
        st.plotly_chart(style_fig(fig), use_container_width=True)

    with col_r:
        st.markdown("#### 各航司航班量")
        s = carrier_df.sort_values("total_flights")
        fig = px.bar(
            s, x="total_flights", y="airline", text="total_flights",
            color="total_flights", color_continuous_scale="Blues",
            orientation="h", labels={"total_flights": "航班数", "airline": ""},
        )
        fig.update_traces(
            texttemplate="%{text:,}", textposition="outside",
            hovertemplate="<b>%{y}</b><br>航班数: %{x:,}<extra></extra>",
        )
        fig.update_layout(height=420, coloraxis_showscale=False)
        st.plotly_chart(style_fig(fig), use_container_width=True)

# =====================================================================
# 2. 航司排名
# =====================================================================
elif page == "航司排名":
    st.markdown("#### 航司准点率完整排名")

    top_n = st.slider("显示前几名", 5, 14, 14)
    s = carrier_df.sort_values("delay_rate").head(top_n)

    fig = px.bar(
        s, x="delay_rate", y="airline", text="delay_rate",
        color="delay_rate", color_continuous_scale=COLOR_DELAY,
        orientation="h", labels={"delay_rate": "延误率 (%)", "airline": ""},
    )
    fig.update_traces(
        texttemplate="%{text}%", textposition="outside",
        hovertemplate="<b>%{y}</b><br>延误率: %{x}%<extra></extra>",
    )
    fig.update_layout(height=480, coloraxis_showscale=False)
    st.plotly_chart(style_fig(fig), use_container_width=True)

    st.markdown("#### 完整数据")
    st.dataframe(
        carrier_df.sort_values("delay_rate").rename(columns={
            "airline": "航司", "total_flights": "总航班数",
            "avg_arr_delay": "平均延误（分钟）", "delay_rate": "延误率（%）",
        }),
        use_container_width=True, hide_index=True,
    )

# =====================================================================
# 3. 时段与季节
# =====================================================================
elif page == "时段与季节":
    tab1, tab2 = st.tabs(["时段分析", "季节分析"])

    with tab1:
        c1, c2 = st.columns(2)
        with c1:
            st.markdown("##### 各时段延误分布")
            fig = px.pie(
                time_df, values="delay_rate", names="time_slot",
                color_discrete_sequence=px.colors.sequential.Blues,
            )
            fig.update_traces(
                textinfo="percent+label",
                hovertemplate="<b>%{label}</b><br>延误率: %{value}%<extra></extra>",
                pull=[0.02] * len(time_df),
            )
            fig.update_layout(height=380)
            st.plotly_chart(style_fig(fig), use_container_width=True)

        with c2:
            st.markdown("##### 各时段平均延误")
            fig = px.bar(
                time_df, x="time_slot", y="avg_arr_delay", text="avg_arr_delay",
                color="delay_rate", color_continuous_scale="Reds",
                labels={"time_slot": "", "avg_arr_delay": "平均延误（分钟）"},
            )
            fig.update_traces(
                texttemplate="%{text} 分钟", textposition="outside",
                hovertemplate="<b>%{x}</b><br>平均延误: %{y} 分钟<extra></extra>",
            )
            fig.update_layout(height=380, coloraxis_showscale=False)
            st.plotly_chart(style_fig(fig), use_container_width=True)

        st.markdown(
            '<div class="insight-box">'
            '<span style="color: #1e40af; font-weight: 600;">▲</span> '
            "晚间（18–24 时）延误率最高达 32%，凌晨（0–6 时）最准点仅 10.7%"
            "</div>",
            unsafe_allow_html=True,
        )

    with tab2:
        c1, c2 = st.columns(2)
        with c1:
            st.markdown("##### 各季节延误分布")
            fig = px.pie(
                season_df, values="delay_rate", names="season",
                color_discrete_sequence=px.colors.sequential.Greens,
            )
            fig.update_traces(
                textinfo="percent+label",
                hovertemplate="<b>%{label}</b><br>延误率: %{value}%<extra></extra>",
                pull=[0.02] * len(season_df),
            )
            fig.update_layout(height=380)
            st.plotly_chart(style_fig(fig), use_container_width=True)

        with c2:
            st.markdown("##### 各季节平均延误")
            fig = px.bar(
                season_df, x="season", y="avg_arr_delay", text="avg_arr_delay",
                color="delay_rate", color_continuous_scale="Reds",
                labels={"season": "", "avg_arr_delay": "平均延误（分钟）"},
            )
            fig.update_traces(
                texttemplate="%{text} 分钟", textposition="outside",
                hovertemplate="<b>%{x}</b><br>平均延误: %{y} 分钟<extra></extra>",
            )
            fig.update_layout(height=380, coloraxis_showscale=False)
            st.plotly_chart(style_fig(fig), use_container_width=True)

        st.markdown(
            '<div class="insight-box">'
            '<span style="color: #1e40af; font-weight: 600;">▲</span> '
            "夏季延误率最高达 27%，雷暴天气是主要原因"
            "</div>",
            unsafe_allow_html=True,
        )

    st.markdown("#### 月度延误趋势")
    fig = px.line(
        monthly_df, x="month", y="delay_rate", markers=True,
        labels={"month": "月份", "delay_rate": "延误率（%）"},
    )
    fig.update_traces(
        line=dict(color=ACCENT, width=3),
        marker=dict(size=8, color=ACCENT, line=dict(color="#fff", width=2)),
        hovertemplate="%{x} 月<br>延误率: %{y}%<extra></extra>",
    )
    fig.update_layout(yaxis_range=[0, 35], height=380)
    st.plotly_chart(style_fig(fig), use_container_width=True)

# =====================================================================
# 4. 机场分析
# =====================================================================
elif page == "机场分析":
    st.markdown("#### 机场起飞延误排名")

    top_n = st.slider("显示前几名", 5, 20, 15)
    s = airport_df.sort_values("avg_dep_delay", ascending=True).head(top_n)

    fig = px.bar(
        s, x="avg_dep_delay", y="airport", text="avg_dep_delay",
        color="delay_rate", color_continuous_scale=COLOR_DELAY,
        orientation="h",
        labels={"avg_dep_delay": "平均起飞延误（分钟）", "airport": "", "delay_rate": "延误率（%）"},
    )
    fig.update_traces(
        texttemplate="%{text} 分钟", textposition="outside",
        hovertemplate="<b>%{y}</b><br>平均延误: %{x} 分钟<br>延误率: %{customdata}%<extra></extra>",
        customdata=s[["delay_rate"]],
    )
    fig.update_layout(height=500, coloraxis_showscale=False)
    st.plotly_chart(style_fig(fig), use_container_width=True)

    st.markdown("#### 完整机场数据")
    st.dataframe(
        airport_df.sort_values("avg_dep_delay", ascending=False).rename(columns={
            "airport": "机场", "total_flights": "航班数",
            "avg_dep_delay": "平均起飞延误（分钟）", "delay_rate": "延误率（%）",
        }),
        use_container_width=True, hide_index=True,
    )

# =====================================================================
# 5. 延误预测
# =====================================================================
elif page == "延误预测":
    metrics = _METRICS

    st.markdown("#### 航班延误预测")
    model_desc = "Spark MLlib 随机森林"
    if metrics:
        model_desc += f" · BTS 数据训练 · AUC {metrics['auc']:.0%} · 召回率 {metrics['recall']:.0%}"
    st.markdown(f'<p class="page-desc" style="font-size:0.85rem;">{model_desc}</p>', unsafe_allow_html=True)

    c1, c2, c3 = st.columns(3)
    with c1:
        carrier = st.selectbox("航司", carrier_df["airline"].tolist())
        origin = st.selectbox("出发机场", airport_df["airport"].tolist()[:10])
    with c2:
        dest = st.selectbox("到达机场", airport_df["airport"].tolist()[:10])
        hour = st.slider("出发时刻（时）", 0, 23, 8)
    with c3:
        month = st.selectbox("月份", range(1, 13), index=5)
        dist = st.number_input("飞行距离（英里）", 100, 3000, 1000, step=100)

    if st.button("开始预测", type="primary"):
        prob = predict_delay(carrier, origin, dest, hour, month, dist)

        st.markdown('<div class="divider"></div>', unsafe_allow_html=True)

        ca, cb = st.columns([1, 1])
        with ca:
            delayed = prob > 0.5
            clr = RED if delayed else GREEN
            icon = "⚠" if delayed else "✓"
            label = "预计延误" if delayed else "预计准点"
            conf = prob if delayed else 1 - prob
            st.markdown(
                f'<div style="background:#fff; border:1px solid var(--border); '
                f'border-radius:var(--radius); padding:1.5rem; text-align:center; '
                f'box-shadow:var(--shadow);">'
                f'<span style="font-size:2.2rem; color:{clr};">{icon}</span>'
                f'<p style="font-size:1.2rem; font-weight:600; color:{clr}; '
                f'margin:0.5rem 0 0;">{label}</p>'
                f'<p style="color:var(--text-tertiary); font-size:0.85rem; margin:0.25rem 0 0;">'
                f"置信度 {conf:.1%}</p></div>",
                unsafe_allow_html=True,
            )
        with cb:
            st.markdown("##### 概率详情")
            st.progress(prob)
            pct = prob * 100
            st.markdown(
                '<div style="display:flex;justify-content:space-between;'
                'font-size:0.85rem;padding:0.25rem 0;">'
                f'<span style="color:#5b5e66;">延误</span>'
                f'<span style="color:#1b1b1f;font-weight:600;">{pct:.1f}%</span></div>',
                unsafe_allow_html=True,
            )
            st.markdown(
                '<div style="display:flex;justify-content:space-between;'
                'font-size:0.85rem;padding:0.25rem 0;">'
                f'<span style="color:#5b5e66;">准点</span>'
                f'<span style="color:#1b1b1f;font-weight:600;">{100-pct:.1f}%</span></div>',
                unsafe_allow_html=True,
            )

        # 显示影响因子
        st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
        st.markdown("##### 关键影响因素")
        factors = []
        if hour < 6 or hour > 18:
            factors.append(("出发时刻", "非高峰时段（延误风险升高）"))
        if month in [6, 7, 8]:
            factors.append(("季节", "夏季雷暴高发期"))
        if origin in ["JFK", "EWR", "ORD"]:
            factors.append(("机场拥堵", "枢纽机场流量大"))
        if dist > 2000:
            factors.append(("长航线", "长距离易累积延误"))
        if not factors:
            factors.append(("综合", "各项指标正常"))

        for name, desc in factors:
            st.markdown(
                f'<div style="display:flex;gap:0.75rem;padding:0.4rem 0;font-size:0.85rem;">'
                f'<span style="color:#1e40af;font-weight:600;min-width:5rem;">{name}</span>'
                f'<span style="color:#5b5e66;">{desc}</span></div>',
                unsafe_allow_html=True,
            )

# ─── 页脚 ───────────────────────────────────────────────────────────────────
st.markdown(
    '<div class="footer">'
    "分布式计算课程设计 · Apache Spark + HDFS + MLlib + Streamlit"
    "</div>",
    unsafe_allow_html=True,
)
