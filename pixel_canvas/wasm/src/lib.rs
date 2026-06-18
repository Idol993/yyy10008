use wasm_bindgen::prelude::*;
use wasm_bindgen::Clamped;
use web_sys::{CanvasRenderingContext2d, HtmlCanvasElement, ImageData};
use std::collections::HashMap;

const CANVAS_WIDTH: u32 = 1000;
const CANVAS_HEIGHT: u32 = 1000;
const TOTAL_PIXELS: usize = (CANVAS_WIDTH * CANVAS_HEIGHT) as usize;

#[derive(Clone, Copy)]
struct Pixel {
    color: u32,
    timestamp: u64,
    version: u32,
}

#[wasm_bindgen]
pub struct PixelCanvasWasm {
    pixels: Vec<Pixel>,
    dirty_rects: Vec<(u32, u32, u32, u32)>,
    vector_clock: HashMap<String, u64>,
    user_id: String,
    last_render_ts: f64,
}

#[wasm_bindgen]
impl PixelCanvasWasm {
    #[wasm_bindgen(constructor)]
    pub fn new(user_id: &str) -> Self {
        let default_pixel = Pixel {
            color: 0xFFFFFFFF,
            timestamp: 0,
            version: 0,
        };
        Self {
            pixels: vec![default_pixel; TOTAL_PIXELS],
            dirty_rects: Vec::new(),
            vector_clock: HashMap::new(),
            user_id: user_id.to_string(),
            last_render_ts: 0.0,
        }
    }

    pub fn set_user_id(&mut self, user_id: &str) {
        self.user_id = user_id.to_string();
    }

    pub fn get_user_id(&self) -> String {
        self.user_id.clone()
    }

    #[inline]
    fn pixel_index(x: u32, y: u32) -> usize {
        (y * CANVAS_WIDTH + x) as usize
    }

    #[inline]
    fn in_bounds(x: u32, y: u32) -> bool {
        x < CANVAS_WIDTH && y < CANVAS_HEIGHT
    }

    pub fn set_pixel(&mut self, x: u32, y: u32, color_hex: &str, timestamp: f64) -> bool {
        if !Self::in_bounds(x, y) {
            return false;
        }

        let color = Self::parse_hex_color(color_hex);
        let ts = timestamp as u64;
        let idx = Self::pixel_index(x, y);
        let current = self.pixels[idx];

        if ts > current.timestamp || (ts == current.timestamp && self.should_update(current)) {
            self.pixels[idx] = Pixel {
                color,
                timestamp: ts,
                version: current.version + 1,
            };
            self.mark_dirty(x, y);
            self.bump_vector_clock();
            true
        } else {
            false
        }
    }

    pub fn set_pixel_rgba(&mut self, x: u32, y: u32, r: u8, g: u8, b: u8, timestamp: f64) -> bool {
        if !Self::in_bounds(x, y) {
            return false;
        }
        let color = Self::rgba_to_u32(r, g, b, 255);
        let ts = timestamp as u64;
        let idx = Self::pixel_index(x, y);
        let current = self.pixels[idx];

        if ts > current.timestamp {
            self.pixels[idx] = Pixel {
                color,
                timestamp: ts,
                version: current.version + 1,
            };
            self.mark_dirty(x, y);
            true
        } else {
            false
        }
    }

    fn should_update(&self, _current: Pixel) -> bool {
        true
    }

    fn bump_vector_clock(&mut self) {
        let counter = self.vector_clock.entry(self.user_id.clone()).or_insert(0);
        *counter += 1;
    }

    pub fn apply_remote_op(&mut self, x: u32, y: u32, color_hex: &str, timestamp: f64, remote_user: &str) -> bool {
        if !Self::in_bounds(x, y) {
            return false;
        }

        let color = Self::parse_hex_color(color_hex);
        let ts = timestamp as u64;
        let idx = Self::pixel_index(x, y);
        let current = self.pixels[idx];

        let should_apply = if ts > current.timestamp {
            true
        } else if ts < current.timestamp {
            false
        } else {
            remote_user >= &self.user_id
        };

        if should_apply {
            self.pixels[idx] = Pixel {
                color,
                timestamp: ts,
                version: current.version + 1,
            };
            self.mark_dirty(x, y);
            true
        } else {
            false
        }
    }

    pub fn apply_batch(&mut self, ops_js: &JsValue) -> u32 {
        let ops: Vec<(u32, u32, String, f64, String)> = match ops_js.into_serde() {
            Ok(v) => v,
            Err(_) => return 0,
        };

        let mut applied = 0u32;
        for (x, y, color, ts, user) in ops {
            if self.apply_remote_op(x, y, &color, ts, &user) {
                applied += 1;
            }
        }
        applied
    }

    pub fn load_compressed_snapshot(&mut self, compressed: &[u8]) -> bool {
        let decompressed = match Self::simple_decompress(compressed) {
            Some(v) => v,
            None => return false,
        };

        let mut offset = 0usize;
        while offset + 10 <= decompressed.len() {
            let x = u16::from_le_bytes([decompressed[offset], decompressed[offset + 1]]) as u32;
            let y = u16::from_le_bytes([decompressed[offset + 2], decompressed[offset + 3]]) as u32;
            let color = u32::from_le_bytes([
                decompressed[offset + 4],
                decompressed[offset + 5],
                decompressed[offset + 6],
                decompressed[offset + 7],
            ]);
            let ts = u16::from_le_bytes([decompressed[offset + 8], decompressed[offset + 9]]) as u64;

            if Self::in_bounds(x, y) {
                let idx = Self::pixel_index(x, y);
                self.pixels[idx] = Pixel {
                    color,
                    timestamp: ts,
                    version: 1,
                };
                self.mark_dirty(x, y);
            }
            offset += 10;
        }
        true
    }

    pub fn load_full_snapshot(&mut self, pixels: &[u8]) -> bool {
        if pixels.len() < TOTAL_PIXELS * 4 {
            return false;
        }
        for i in 0..TOTAL_PIXELS {
            let base = i * 4;
            self.pixels[i] = Pixel {
                color: Self::rgba_to_u32(
                    pixels[base],
                    pixels[base + 1],
                    pixels[base + 2],
                    pixels[base + 3],
                ),
                timestamp: 1,
                version: 1,
            };
        }
        self.mark_all_dirty();
        true
    }

    fn mark_dirty(&mut self, x: u32, y: u32) {
        self.dirty_rects.push((x, y, 1, 1));
    }

    fn mark_all_dirty(&mut self) {
        self.dirty_rects.push((0, 0, CANVAS_WIDTH, CANVAS_HEIGHT));
    }

    pub fn clear_dirty(&mut self) {
        self.dirty_rects.clear();
    }

    pub fn dirty_count(&self) -> u32 {
        self.dirty_rects.len() as u32
    }

    pub fn render(&mut self, ctx: &CanvasRenderingContext2d, canvas: &HtmlCanvasElement) -> f64 {
        let perf = web_sys::window().unwrap().performance().unwrap();
        let start = perf.now();

        if self.dirty_rects.is_empty() {
            self.dirty_rects.push((0, 0, CANVAS_WIDTH, CANVAS_HEIGHT));
        }

        let merged = self.merge_dirty_rects();

        for (rx, ry, rw, rh) in merged {
            let real_rw = std::cmp::min(rw, CANVAS_WIDTH - rx);
            let real_rh = std::cmp::min(rh, CANVAS_HEIGHT - ry);

            let mut buffer: Vec<u8> = vec![0u8; (real_rw * real_rh * 4) as usize];

            for py in 0..real_rh {
                for px in 0..real_rw {
                    let canvas_x = rx + px;
                    let canvas_y = ry + py;
                    if !Self::in_bounds(canvas_x, canvas_y) {
                        continue;
                    }
                    let p = self.pixels[Self::pixel_index(canvas_x, canvas_y)];
                    let buf_idx = ((py * real_rw + px) * 4) as usize;
                    buffer[buf_idx] = (p.color >> 24) as u8;
                    buffer[buf_idx + 1] = (p.color >> 16) as u8;
                    buffer[buf_idx + 2] = (p.color >> 8) as u8;
                    buffer[buf_idx + 3] = p.color as u8;
                }
            }

            let image_data = ImageData::new_with_u8_clamped_array_and_sh(
                Clamped(&buffer), real_rw, real_rh
            ).unwrap();

            ctx.put_image_data(&image_data, rx as f64, ry as f64).unwrap();
        }

        self.dirty_rects.clear();

        let end = perf.now();
        self.last_render_ts = end - start;
        self.last_render_ts
    }

    fn merge_dirty_rects(&self) -> Vec<(u32, u32, u32, u32)> {
        if self.dirty_rects.len() > 500 {
            return vec![(0, 0, CANVAS_WIDTH, CANVAS_HEIGHT)];
        }

        let mut result = Vec::new();
        let mut used = vec![false; self.dirty_rects.len()];

        for i in 0..self.dirty_rects.len() {
            if used[i] {
                continue;
            }
            let (mut x1, mut y1, mut w, mut h) = self.dirty_rects[i];
            let mut x2 = x1 + w;
            let mut y2 = y1 + h;
            used[i] = true;

            loop {
                let mut merged = false;
                for j in (i + 1)..self.dirty_rects.len() {
                    if used[j] {
                        continue;
                    }
                    let (jx1, jy1, jw, jh) = self.dirty_rects[j];
                    let jx2 = jx1 + jw;
                    let jy2 = jy1 + jh;

                    if x1 <= jx2 + 2 && jx1 <= x2 + 2 && y1 <= jy2 + 2 && jy1 <= y2 + 2 {
                        x1 = std::cmp::min(x1, jx1);
                        y1 = std::cmp::min(y1, jy1);
                        x2 = std::cmp::max(x2, jx2);
                        y2 = std::cmp::max(y2, jy2);
                        used[j] = true;
                        merged = true;
                    }
                }
                if !merged {
                    break;
                }
            }
            result.push((x1, y1, x2 - x1, y2 - y1));
        }
        result
    }

    pub fn compute_diff(&self, from_version: u32) -> JsValue {
        let mut diff = Vec::new();
        for i in 0..TOTAL_PIXELS {
            let p = self.pixels[i];
            if p.version > from_version && p.timestamp > 0 {
                let x = (i as u32) % CANVAS_WIDTH;
                let y = (i as u32) / CANVAS_WIDTH;
                diff.push((x, y, Self::u32_to_hex(p.color)));
            }
        }
        JsValue::from_serde(&diff).unwrap_or(JsValue::NULL)
    }

    pub fn compress_diff(&self, from_version: u32) -> Vec<u8> {
        let mut raw = Vec::new();
        for i in 0..TOTAL_PIXELS {
            let p = self.pixels[i];
            if p.version > from_version && p.timestamp > 0 {
                let x = (i as u32) % CANVAS_WIDTH;
                let y = (i as u32) / CANVAS_WIDTH;
                raw.extend_from_slice(&x.to_le_bytes());
                raw.extend_from_slice(&y.to_le_bytes());
                raw.extend_from_slice(&p.color.to_le_bytes());
            }
        }
        Self::simple_compress(&raw)
    }

    pub fn get_pixel_color(&self, x: u32, y: u32) -> String {
        if !Self::in_bounds(x, y) {
            return "#000000".to_string();
        }
        let p = self.pixels[Self::pixel_index(x, y)];
        Self::u32_to_hex(p.color)
    }

    pub fn get_pixel_version(&self, x: u32, y: u32) -> u32 {
        if !Self::in_bounds(x, y) { return 0; }
        self.pixels[Self::pixel_index(x, y)].version
    }

    pub fn dimensions(&self) -> JsValue {
        JsValue::from_serde(&(CANVAS_WIDTH, CANVAS_HEIGHT)).unwrap()
    }

    fn parse_hex_color(hex: &str) -> u32 {
        let h = hex.trim_start_matches('#');
        if h.len() != 6 {
            return 0xFFFFFFFF;
        }
        let bytes = match (u8::from_str_radix(&h[0..2], 16),
                          u8::from_str_radix(&h[2..4], 16),
                          u8::from_str_radix(&h[4..6], 16)) {
            (Ok(r), Ok(g), Ok(b)) => (r, g, b),
            _ => return 0xFFFFFFFF,
        };
        Self::rgba_to_u32(bytes.0, bytes.1, bytes.2, 255)
    }

    fn rgba_to_u32(r: u8, g: u8, b: u8, a: u8) -> u32 {
        ((r as u32) << 24) | ((g as u32) << 16) | ((b as u32) << 8) | (a as u32)
    }

    fn u32_to_hex(c: u32) -> String {
        let r = (c >> 24) as u8;
        let g = (c >> 16) as u8;
        let b = (c >> 8) as u8;
        format!("#{:02x}{:02x}{:02x}", r, g, b)
    }

    fn simple_compress(data: &[u8]) -> Vec<u8> {
        if data.len() == 0 {
            return Vec::new();
        }

        let mut result = Vec::with_capacity(data.len() / 2);
        let mut i = 0;
        while i < data.len() {
            let mut count: u16 = 1;
            while count < 65535 && i + (count as usize) < data.len() && data[i] == data[i + count as usize] {
                count += 1;
            }
            if count > 2 {
                result.push(0xFF);
                result.extend_from_slice(&count.to_le_bytes());
                result.push(data[i]);
                i += count as usize;
            } else {
                for _ in 0..count {
                    result.push(data[i]);
                    i += 1;
                }
            }
        }
        result
    }

    fn simple_decompress(data: &[u8]) -> Option<Vec<u8>> {
        let mut result = Vec::with_capacity(data.len() * 2);
        let mut i = 0;
        while i < data.len() {
            if data[i] == 0xFF {
                if i + 3 >= data.len() {
                    return None;
                }
                let count = u16::from_le_bytes([data[i + 1], data[i + 2]]) as usize;
                let value = data[i + 3];
                for _ in 0..count {
                    result.push(value);
                }
                i += 4;
            } else {
                result.push(data[i]);
                i += 1;
            }
        }
        Some(result)
    }

    pub fn vector_clock_js(&self) -> JsValue {
        JsValue::from_serde(&self.vector_clock).unwrap_or(JsValue::NULL)
    }

    pub fn merge_vector_clock(&mut self, remote_js: &JsValue) {
        let remote: HashMap<String, u64> = match remote_js.into_serde() {
            Ok(v) => v,
            Err(_) => return,
        };
        for (k, v) in remote {
            let current = self.vector_clock.entry(k).or_insert(0);
            if v > *current {
                *current = v;
            }
        }
    }

    pub fn last_render_time(&self) -> f64 {
        self.last_render_ts
    }

    pub fn fill_rect(&mut self, x1: u32, y1: u32, x2: u32, y2: u32, color_hex: &str, timestamp: f64) -> u32 {
        let sx = std::cmp::min(x1, x2);
        let sy = std::cmp::min(y1, y2);
        let ex = std::cmp::min(std::cmp::max(x1, x2), CANVAS_WIDTH);
        let ey = std::cmp::min(std::cmp::max(y1, y2), CANVAS_HEIGHT);

        let color = Self::parse_hex_color(color_hex);
        let ts = timestamp as u64;
        let mut painted = 0u32;

        for y in sy..ey {
            for x in sx..ex {
                let idx = Self::pixel_index(x, y);
                let current = self.pixels[idx];
                if ts >= current.timestamp {
                    self.pixels[idx] = Pixel {
                        color,
                        timestamp: ts,
                        version: current.version + 1,
                    };
                    painted += 1;
                }
            }
        }
        if painted > 0 {
            self.dirty_rects.push((sx, sy, ex - sx, ey - sy));
            self.bump_vector_clock();
        }
        painted
    }
}
