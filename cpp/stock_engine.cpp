// C++23 analysis core for the NYSE Trading Floor.
// Pure math: candle features for the XGBoost / TensorFlow / scikit-learn brains
// and order-flow shares for the Order Book Brain. No network, no credentials,
// no orders. Loaded from Python with ctypes (native_engine.py); every result is
// checked against the numpy reference in stock_ml.py by test_nyse_floor.py.
#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <exception>
#include <numbers>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

constexpr int kWarmup = 60;
constexpr int kFeatures = 22;
thread_local std::string g_error;

template <class F>
int guarded(F f) noexcept {
    try { g_error.clear(); return f(); }
    catch (const std::exception& e) { g_error = e.what(); }
    catch (...) { g_error = "unknown native engine failure"; }
    return -1;
}

std::vector<double> ema(std::span<const double> x, int n) {
    std::vector<double> out(x.size());
    if (x.empty()) return out;
    const double a = 2.0 / (n + 1);
    out[0] = x[0];
    for (std::size_t i = 1; i < x.size(); ++i) out[i] = out[i - 1] + a * (x[i] - out[i - 1]);
    return out;
}

std::vector<double> rsi(std::span<const double> c, int n = 14) {
    std::vector<double> out(c.size(), std::nan(""));
    if (static_cast<int>(c.size()) <= n) return out;
    double ag = 0, al = 0;
    for (int i = 0; i < n; ++i) {
        const double d = c[i + 1] - c[i];
        ag += std::max(d, 0.0);
        al += std::max(-d, 0.0);
    }
    ag /= n; al /= n;
    auto val = [](double g, double l) { return l == 0 ? 100.0 : 100.0 - 100.0 / (1.0 + g / l); };
    out[n] = val(ag, al);
    for (std::size_t i = n + 1; i < c.size(); ++i) {
        const double d = c[i] - c[i - 1];  // numpy diff index i-1
        ag = (ag * (n - 1) + std::max(d, 0.0)) / n;
        al = (al * (n - 1) + std::max(-d, 0.0)) / n;
        out[i] = val(ag, al);
    }
    return out;
}

std::vector<double> atr(std::span<const double> h, std::span<const double> l, std::span<const double> c, int n = 14) {
    const std::size_t m = c.size();
    std::vector<double> tr(m), out(m);
    for (std::size_t i = 0; i < m; ++i) {
        const double pc = i ? c[i - 1] : c[0];
        tr[i] = std::max(h[i] - l[i], std::max(std::abs(h[i] - pc), std::abs(l[i] - pc)));
    }
    const std::size_t k = std::min<std::size_t>(n, m);
    double mean = 0;
    for (std::size_t i = 0; i < k; ++i) mean += tr[i];
    mean = k ? mean / k : 0;
    for (std::size_t i = 0; i < k; ++i) out[i] = mean;
    for (std::size_t i = n; i < m; ++i) out[i] = (out[i - 1] * (n - 1) + tr[i]) / n;
    return out;
}

std::vector<double> chandelier(std::span<const double> h, std::span<const double> l, std::span<const double> c,
                               int n = 22, double mult = 3.0) {
    const auto a = atr(h, l, c, n);
    std::vector<double> d(c.size(), 0.0);
    bool have = false;
    double ls = 0, ss = 0;
    int direction = 0;
    for (std::size_t i = n; i < c.size(); ++i) {
        const auto hi = *std::max_element(h.begin() + (i - n + 1), h.begin() + i + 1);
        const auto lo = *std::min_element(l.begin() + (i - n + 1), l.begin() + i + 1);
        double nls = hi - mult * a[i], nss = lo + mult * a[i];
        if (have && c[i - 1] > ls) nls = std::max(nls, ls);
        if (have && c[i - 1] < ss) nss = std::min(nss, ss);
        if (have && c[i] > ss) direction = 1;
        else if (have && c[i] < ls) direction = -1;
        ls = nls; ss = nss; have = true;
        d[i] = direction;
    }
    return d;
}

// numpy.convolve(x, ones(w)/w, "full")[:len(x)] == trailing mean with a short start
std::vector<double> trailing_sum(std::span<const double> x, int w, bool mean) {
    std::vector<double> out(x.size());
    double s = 0;
    for (std::size_t i = 0; i < x.size(); ++i) {
        s += x[i];
        if (static_cast<int>(i) >= w) s -= x[i - w];
        out[i] = mean ? s / w : s;
    }
    return out;
}

int features(const double* ts, const double* h, const double* l, const double* c, const double* v,
             int n, double* out, int capacity) {
    if (n < 0 || !ts || !h || !l || !c || !v || !out) throw std::invalid_argument("bad arguments");
    if (n <= kWarmup) return 0;
    const int rows = n - kWarmup;
    if (capacity < rows) throw std::invalid_argument("output buffer too small");
    for (int i = 0; i < n; ++i)
        if (!std::isfinite(h[i]) || !std::isfinite(l[i]) || !std::isfinite(c[i]) || !std::isfinite(v[i]) || c[i] <= 0)
            throw std::invalid_argument("non-finite or non-positive bar");
    std::span<const double> H(h, n), L(l, n), C(c, n), V(v, n);
    const auto e12 = ema(C, 12), e26 = ema(C, 26), e20 = ema(C, 20), e50 = ema(C, 50);
    std::vector<double> macd(n);
    for (int i = 0; i < n; ++i) macd[i] = e12[i] - e26[i];
    const auto sig = ema(macd, 9);
    std::vector<double> hist(n);
    for (int i = 0; i < n; ++i) hist[i] = macd[i] - sig[i];
    const auto r = rsi(C), a = atr(H, L, C), ce = chandelier(H, L, C);
    const auto va20 = trailing_sum(V, 20, true), va5 = trailing_sum(V, 5, true);
    std::vector<double> up(n, 0.0);
    for (int i = 1; i < n; ++i) up[i] = C[i] > C[i - 1] ? 1.0 : 0.0;
    const auto up10 = trailing_sum(up, 10, false);
    constexpr double tau = 2 * std::numbers::pi;
    for (int i = kWarmup, k = 0; i < n; ++i, ++k) {
        const double p = C[i];
        const double hours = std::fmod(ts[i], 86400.0) / 3600.0;
        std::array<double, kFeatures> row{
            r[i], r[i] - r[i - 1], r[i] - r[i - 3],
            macd[i] / p, hist[i] / p, (hist[i] - hist[i - 1]) / p, (hist[i - 1] - hist[i - 2]) / p, ce[i],
            C[i] / C[i - 1] - 1, C[i] / C[i - 3] - 1, C[i] / C[i - 5] - 1, C[i] / C[i - 15] - 1, C[i] / C[i - 30] - 1,
            a[i] / p, p / e20[i] - 1, p / e50[i] - 1, (H[i] - L[i]) / p,
            va20[i] > 0 ? V[i] / va20[i] : 0.0, va20[i] > 0 ? va5[i] / va20[i] : 0.0,
            up10[i], std::sin(tau * hours / 24), std::cos(tau * hours / 24),
        };
        for (int j = 0; j < kFeatures; ++j) out[k * kFeatures + j] = std::isfinite(row[j]) ? row[j] : 0.0;
    }
    return rows;
}

// Tick-rule order flow: a print above the previous price is a buy, below is a sell,
// unchanged keeps the previous side. Returns [buy share of volume, prints].
int flow(const double* price, const double* size, int n, double* out) {
    if (n < 0 || !out || (n && (!price || !size))) throw std::invalid_argument("bad arguments");
    double buy = 0, total = 0;
    int side = 0, prints = 0;
    for (int i = 0; i < n; ++i) {
        if (!std::isfinite(price[i]) || !std::isfinite(size[i]) || price[i] <= 0 || size[i] <= 0) continue;
        if (i && price[i] > price[i - 1]) side = 1;
        else if (i && price[i] < price[i - 1]) side = -1;
        total += size[i];
        if (side > 0) buy += size[i];
        ++prints;
    }
    out[0] = total > 0 ? buy / total : 0.0;
    out[1] = prints;
    return 0;
}

}  // namespace

extern "C" {
int se_version() noexcept { return 202302; }
int se_feature_count() noexcept { return kFeatures; }
int se_warmup() noexcept { return kWarmup; }
const char* se_error() noexcept { return g_error.c_str(); }
int se_features(const double* ts, const double* h, const double* l, const double* c, const double* v,
                int n, double* out, int capacity) noexcept {
    return guarded([&] { return features(ts, h, l, c, v, n, out, capacity); });
}
int se_flow(const double* price, const double* size, int n, double* out) noexcept {
    return guarded([&] { return flow(price, size, n, out); });
}
}
