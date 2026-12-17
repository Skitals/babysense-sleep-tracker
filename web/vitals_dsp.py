#!/usr/bin/env python3
"""Lightweight, zero-dependency pure-Python respiration (RPM) and
ballistocardiography heart rate (BPM) estimator from the Babysense raw
under-mattress ADC waveform (stream 105).

Uses only Python's standard library (math, cmath, collections, statistics)
so it runs in <1% CPU and <1 MB RAM on a 512 MB Banana Pi M2 Zero with
zero numpy/scipy/OpenBLAS memory overhead.
"""

import cmath
import math
from collections import deque
from statistics import median
from typing import List, Optional, Tuple


def _biquad_bandpass_coeffs(fs: float, f0: float, q: float):
    """Audio EQ Cookbook constant-skirt-gain biquad bandpass coefficients."""
    w0 = 2.0 * math.pi * f0 / fs
    alpha = math.sin(w0) / (2.0 * q)
    cos_w0 = math.cos(w0)
    a0 = 1.0 + alpha
    b0 = alpha / a0
    b1 = 0.0
    b2 = -alpha / a0
    a1 = (-2.0 * cos_w0) / a0
    a2 = (1.0 - alpha) / a0
    return b0, b1, b2, a1, a2


def _biquad_filtfilt(x: List[float], fs: float, lo_hz: float, hi_hz: float) -> List[float]:
    """Zero-phase forward-backward biquad bandpass filter."""
    f0 = math.sqrt(lo_hz * hi_hz)
    bw = max(0.05, hi_hz - lo_hz)
    q = max(0.35, f0 / bw)
    b0, b1, b2, a1, a2 = _biquad_bandpass_coeffs(fs, f0, q)

    def _run(seq):
        out = [0.0] * len(seq)
        x1 = x2 = y1 = y2 = 0.0
        for i, x0 in enumerate(seq):
            y0 = b0 * x0 + b1 * x1 + b2 * x2 - a1 * y1 - a2 * y2
            out[i] = y0
            x2, x1 = x1, x0
            y2, y1 = y1, y0
        return out

    fwd = _run(x)
    fwd.reverse()
    rev = _run(fwd)
    rev.reverse()
    return rev


def _fft_radix2(buf: List[complex]) -> List[complex]:
    """Iterative in-place Cooley-Tukey radix-2 FFT (length must be power of 2)."""
    n = len(buf)
    j = 0
    for i in range(1, n):
        bit = n >> 1
        while j & bit:
            j ^= bit
            bit >>= 1
        j ^= bit
        if i < j:
            buf[i], buf[j] = buf[j], buf[i]

    size = 2
    while size <= n:
        half = size >> 1
        step = -2.0 * math.pi / size
        w_step = complex(math.cos(step), math.sin(step))
        for start in range(0, n, size):
            w = 1.0 + 0.0j
            for k in range(half):
                u = buf[start + k]
                v = w * buf[start + k + half]
                buf[start + k] = u + v
                buf[start + k + half] = u - v
                w *= w_step
        size <<= 1
    return buf


def _dominant_freq(x: List[float], fs: float, lo_hz: float, hi_hz: float, nfft: int = 2048) -> Tuple[Optional[float], float]:
    """Return (peak_freq_hz, snr_ratio) in [lo_hz, hi_hz] via Hann-windowed zero-padded FFT."""
    n = len(x)
    if n < 64:
        return None, 0.0
    m = sum(x) / n
    two_pi_nm1 = 2.0 * math.pi / (n - 1)
    buf = [0j] * nfft
    for i, val in enumerate(x):
        w = 0.5 * (1.0 - math.cos(two_pi_nm1 * i))
        buf[i] = complex((val - m) * w, 0.0)

    spec = _fft_radix2(buf)
    df = fs / nfft
    k_lo = max(1, int(math.ceil(lo_hz / df)))
    k_hi = min((nfft // 2) - 1, int(math.floor(hi_hz / df)))
    if k_hi <= k_lo + 1:
        return None, 0.0

    powers = []
    peak_k = k_lo
    peak_p = -1.0
    for k in range(k_lo, k_hi + 1):
        c = spec[k]
        p = c.real * c.real + c.imag * c.imag
        powers.append(p)
        if p > peak_p:
            peak_p = p
            peak_k = k

    powers.sort()
    med_p = powers[len(powers) // 2] + 1e-12
    snr = peak_p / med_p

    # Parabolic interpolation around peak bin for sub-bin frequency accuracy
    freq = peak_k * df
    if k_lo < peak_k < k_hi:
        p_l = abs(spec[peak_k - 1]) ** 2
        p_c = peak_p
        p_r = abs(spec[peak_k + 1]) ** 2
        denom = (p_l - 2.0 * p_c + p_r)
        if abs(denom) > 1e-12:
            delta = 0.5 * (p_l - p_r) / denom
            if -0.5 <= delta <= 0.5:
                freq = (peak_k + delta) * df

    return freq, snr


class VitalsDSP:
    """Rolling-window pure-Python bandpass + FFT/BCG estimator for RPM and BPM."""

    def __init__(
        self,
        window_sec: float = 18.0,
        default_fs: float = 62.3,
        max_resp_var: float = 1_500_000.0,
        max_hr_var: float = 350_000.0,
    ):
        self.window_sec = window_sec
        self.fs = default_fs
        self.max_resp_var = max_resp_var
        self.max_hr_var = max_hr_var

        self._samples = deque(maxlen=1200)
        self._dts = deque(maxlen=20)
        self._last_ts: Optional[float] = None
        self._packets_since_calc = 0

        self._resp_hist = deque(maxlen=5)
        self._hr_hist = deque(maxlen=5)
        self.last_resp_rpm: Optional[float] = None
        self.last_hrt_bpm: Optional[float] = None
        self.last_resp_ts: float = 0.0
        self.last_hr_ts: float = 0.0
        self.resp_confidence: float = 0.0
        self.hr_confidence: float = 0.0

    def reset(self):
        self._samples.clear()
        self._dts.clear()
        self._resp_hist.clear()
        self._hr_hist.clear()
        self._last_ts = None
        self.last_resp_rpm = None
        self.last_hrt_bpm = None
        self.resp_confidence = 0.0
        self.hr_confidence = 0.0

    def add_chunk(self, ts: float, signal: list, sample_rate_flag: Optional[int] = 1) -> Tuple[Optional[float], Optional[float]]:
        if not signal or sample_rate_flag == 0:
            if sample_rate_flag == 0 and len(self._samples) > 0:
                self.reset()
            return None, None

        if self._last_ts is not None:
            dt = ts - self._last_ts
            if 0.5 <= dt <= 2.5 and len(signal) >= 20:
                self._dts.append(len(signal) / dt)
                if len(self._dts) >= 3:
                    est_fs = float(median(self._dts))
                    self.fs = max(45.0, min(80.0, est_fs))
            elif dt > 10.0:
                self._samples.clear()
                self._resp_hist.clear()
                self._hr_hist.clear()
        self._last_ts = ts

        self._samples.extend(signal)
        self._packets_since_calc += 1

        # Compute once every 4 packets (~4.5s) once >= 10s buffered -> <1% CPU on Pi Zero
        min_samples = int(self.fs * 10.0)
        if len(self._samples) >= min_samples and self._packets_since_calc >= 4:
            self._packets_since_calc = 0
            self._compute(ts)

        resp = self.last_resp_rpm if (ts - self.last_resp_ts) <= 30.0 else None
        hrt = self.last_hrt_bpm if (ts - self.last_hr_ts) <= 30.0 else None
        return resp, hrt

    def _compute(self, ts: float):
        n_win = min(len(self._samples), 1024)
        if n_win < int(self.fs * 10.0):
            return
        arr = [float(v) for v in list(self._samples)[-n_win:]]

        # Recent 5-second variance check for motion artifact gating
        n_recent = min(len(arr), int(self.fs * 5.0))
        rec = arr[-n_recent:]
        rec_mean = sum(rec) / n_recent
        recent_var = sum((v - rec_mean) ** 2 for v in rec) / n_recent
        if recent_var < 2.0:
            return

        arr_mean = sum(arr) / n_win
        x = [v - arr_mean for v in arr]

        # 1. Breathing rate: 0.18 - 1.10 Hz (10.8 - 66.0 rpm)
        if recent_var <= self.max_resp_var:
            try:
                resp_sig = _biquad_filtfilt(x, self.fs, 0.18, 1.10)
                f_resp, snr_resp = _dominant_freq(resp_sig, self.fs, 0.20, 1.05, nfft=2048)
                self.resp_confidence = round(min(50.0, snr_resp), 1)
                if f_resp is not None and snr_resp >= 3.5:
                    rpm = f_resp * 60.0
                    if 12.0 <= rpm <= 65.0:
                        self._resp_hist.append(rpm)
                        self.last_resp_rpm = round(float(median(self._resp_hist)), 1)
                        self.last_resp_ts = ts
            except Exception:
                pass

        # 2. Heart rate (BCG): combine rectified 4-18 Hz envelope + direct 1.4-3.2 Hz fundamental
        if recent_var <= self.max_hr_var:
            try:
                bcg = _biquad_filtfilt(x, self.fs, 4.0, 18.0)
                env = [abs(v) for v in bcg]
                env_bp = _biquad_filtfilt(env, self.fs, 1.30, 3.20)
                f_env, snr_env = _dominant_freq(env_bp, self.fs, 1.35, 3.15, nfft=2048)

                dir_bp = _biquad_filtfilt(x, self.fs, 1.40, 3.20)
                f_dir, snr_dir = _dominant_freq(dir_bp, self.fs, 1.45, 3.15, nfft=2048)

                bpm = None
                conf = 0.0
                if f_env is not None and snr_env >= 3.0 and f_dir is not None and snr_dir >= 6.0:
                    b_env, b_dir = f_env * 60.0, f_dir * 60.0
                    if abs(b_env - b_dir) <= 10.0:
                        bpm = 0.5 * (b_env + b_dir)
                        conf = max(snr_env, snr_dir)
                    elif snr_dir >= 15.0:
                        bpm = b_dir
                        conf = snr_dir
                    else:
                        bpm = b_env
                        conf = snr_env
                elif f_env is not None and snr_env >= 3.0:
                    bpm = f_env * 60.0
                    conf = snr_env
                elif f_dir is not None and snr_dir >= 8.0:
                    bpm = f_dir * 60.0
                    conf = snr_dir

                self.hr_confidence = round(min(50.0, conf), 1)
                if bpm is not None and 80.0 <= bpm <= 190.0:
                    self._hr_hist.append(bpm)
                    self.last_hrt_bpm = round(float(median(self._hr_hist)), 1)
                    self.last_hr_ts = ts
            except Exception:
                pass
