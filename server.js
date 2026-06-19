import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import { randomBytes, timingSafeEqual } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { mkdir, readFile, readdir, stat, unlink, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import sharp from 'sharp';
import ffmpegPath from 'ffmpeg-static';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = __dirname;
const dataDir = path.join(rootDir, 'data');
const dbPath = path.join(dataDir, 'app.db');
const host = process.env.HOST || '0.0.0.0';
const port = Number(process.env.PORT || 8088);
const adminUsername = process.env.ADMIN_USERNAME || 'admin';
const adminPassword = process.env.ADMIN_PASSWORD || 'change-me-now';
const promptProviderApiKey = process.env.PROMPT_PROVIDER_API_KEY || '';
const promptProviderBaseUrl = process.env.PROMPT_PROVIDER_BASE_URL || '';
const promptProviderModel = process.env.PROMPT_PROVIDER_MODEL || '';
const upstreamUserId = process.env.UPSTREAM_USER_ID || '';
const upstreamPassword = process.env.UPSTREAM_PASSWORD || '';
const publicAccessKey = process.env.PUBLIC_ACCESS_KEY || '';
const imageTaskConcurrency = Math.max(1, Number(process.env.IMAGE_TASK_CONCURRENCY || 2));
const videoTaskConcurrency = Math.max(1, Number(process.env.VIDEO_TASK_CONCURRENCY || 1));
const comfySubmitTimeoutMs = Math.max(30000, Number(process.env.COMFY_SUBMIT_TIMEOUT_MS || 120000));
const sessions = new Map();
const publicSessions = new Map();
const comfyToken = { value: '', expiresAt: 0 };
const taskQueue = [];
const activeTaskIds = new Set();
const activeByType = { image: 0, video: 0 };

await mkdir(dataDir, { recursive: true });

const db = new DatabaseSync(dbPath);
db.exec(`
  CREATE TABLE IF NOT EXISTS mode_configs (
    mode_key TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    subtitle TEXT NOT NULL,
    button_label TEXT NOT NULL,
    output_type TEXT NOT NULL,
    requires_upload INTEGER NOT NULL DEFAULT 0,
    default_prompt TEXT NOT NULL,
    result_title TEXT NOT NULL,
    result_meta TEXT NOT NULL,
    image_url TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    sort_order INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS style_configs (
    style_key TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    prompt_prefix TEXT NOT NULL DEFAULT '',
    enabled INTEGER NOT NULL DEFAULT 1,
    sort_order INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS prompt_templates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mode_key TEXT NOT NULL,
    scope_type TEXT NOT NULL DEFAULT 'mode',
    scope_id TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL,
    prompt TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    sort_order INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS waiting_tips (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    status_scope TEXT NOT NULL DEFAULT 'all',
    output_scope TEXT NOT NULL DEFAULT 'all',
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    sort_order INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS providers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    provider_key TEXT NOT NULL UNIQUE,
    type TEXT NOT NULL,
    name TEXT NOT NULL,
    base_url TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    enabled INTEGER NOT NULL DEFAULT 0,
    timeout_ms INTEGER NOT NULL DEFAULT 30000,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS prompt_refine_configs (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    provider_key TEXT NOT NULL DEFAULT 'prompt-openai-compatible',
    system_prompt TEXT NOT NULL,
    temperature REAL NOT NULL DEFAULT 0.4,
    max_tokens INTEGER NOT NULL DEFAULT 900,
    fallback_enabled INTEGER NOT NULL DEFAULT 1,
    enabled INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS provider_calls (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    provider_key TEXT NOT NULL,
    operation TEXT NOT NULL,
    status TEXT NOT NULL,
    status_code INTEGER,
    duration_ms INTEGER NOT NULL,
    error_code TEXT NOT NULL DEFAULT '',
    prompt_chars INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS upstream_apps (
    mode_key TEXT PRIMARY KEY,
    provider_key TEXT NOT NULL DEFAULT 'comfyai',
    generate_id TEXT NOT NULL DEFAULT '',
    app_id TEXT NOT NULL DEFAULT '',
    generate_type TEXT NOT NULL DEFAULT '188',
    prompt_node_id TEXT NOT NULL DEFAULT '',
    upload_node_id TEXT NOT NULL DEFAULT '',
    upload_slots_json TEXT NOT NULL DEFAULT '{}',
    enabled INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS upstream_app_candidates (
    generate_id TEXT PRIMARY KEY,
    app_id TEXT NOT NULL DEFAULT '',
    generate_type TEXT NOT NULL DEFAULT '188',
    biz_id TEXT NOT NULL DEFAULT '',
    name TEXT NOT NULL DEFAULT '',
    cover_url TEXT NOT NULL DEFAULT '',
    credits TEXT NOT NULL DEFAULT '',
    used_count INTEGER NOT NULL DEFAULT 0,
    prompt_node_id TEXT NOT NULL DEFAULT '',
    upload_node_id TEXT NOT NULL DEFAULT '',
    suggested_mode TEXT NOT NULL DEFAULT '',
    adult_flag INTEGER NOT NULL DEFAULT 0,
    option_summary_json TEXT NOT NULL DEFAULT '{}',
    source_query TEXT NOT NULL DEFAULT '',
    public_enabled INTEGER NOT NULL DEFAULT 0,
    public_description TEXT NOT NULL DEFAULT '',
    public_doc TEXT NOT NULL DEFAULT '',
    public_sort_order INTEGER NOT NULL DEFAULT 0,
    nav_enabled INTEGER NOT NULL DEFAULT 0,
    nav_sort_order INTEGER NOT NULL DEFAULT 100,
    nav_label TEXT NOT NULL DEFAULT '',
    prompt_refine_enabled INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    mode_key TEXT NOT NULL,
    status TEXT NOT NULL,
    provider_key TEXT NOT NULL DEFAULT 'comfyai',
    upstream_request_id TEXT NOT NULL DEFAULT '',
    prompt_original TEXT NOT NULL DEFAULT '',
    prompt_final TEXT NOT NULL DEFAULT '',
    negative_prompt TEXT NOT NULL DEFAULT '',
    params_json TEXT NOT NULL DEFAULT '{}',
    input_file_path TEXT NOT NULL DEFAULT '',
    input_file_name TEXT NOT NULL DEFAULT '',
    input_mime_type TEXT NOT NULL DEFAULT '',
    output_url TEXT NOT NULL DEFAULT '',
    output_type TEXT NOT NULL DEFAULT 'image',
    error_code TEXT NOT NULL DEFAULT '',
    error_message TEXT NOT NULL DEFAULT '',
    credits_deduct TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TEXT
  );

  CREATE TABLE IF NOT EXISTS task_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL,
    from_status TEXT NOT NULL DEFAULT '',
    to_status TEXT NOT NULL,
    message TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS task_debug_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL,
    stage TEXT NOT NULL,
    direction TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS media_files (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    mime_type TEXT NOT NULL DEFAULT '',
    local_path TEXT NOT NULL,
    public_url TEXT NOT NULL,
    size_bytes INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS audit_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    target_type TEXT NOT NULL,
    target_id TEXT NOT NULL,
    diff_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
  );
`);

ensureColumn('prompt_refine_configs', 'fallback_enabled', 'INTEGER NOT NULL DEFAULT 1');
ensureColumn('prompt_templates', 'scope_type', "TEXT NOT NULL DEFAULT 'mode'");
ensureColumn('prompt_templates', 'scope_id', "TEXT NOT NULL DEFAULT ''");
db.prepare("UPDATE prompt_templates SET scope_type = 'mode', scope_id = mode_key WHERE scope_id = ''").run();
ensureColumn('upstream_apps', 'upload_node_id', "TEXT NOT NULL DEFAULT ''");
ensureColumn('upstream_apps', 'upload_slots_json', "TEXT NOT NULL DEFAULT '{}'");
ensureColumn('upstream_app_candidates', 'public_enabled', 'INTEGER NOT NULL DEFAULT 0');
ensureColumn('upstream_app_candidates', 'public_description', "TEXT NOT NULL DEFAULT ''");
ensureColumn('upstream_app_candidates', 'public_doc', "TEXT NOT NULL DEFAULT ''");
ensureColumn('upstream_app_candidates', 'public_sort_order', 'INTEGER NOT NULL DEFAULT 0');
ensureColumn('upstream_app_candidates', 'nav_enabled', 'INTEGER NOT NULL DEFAULT 0');
ensureColumn('upstream_app_candidates', 'nav_sort_order', 'INTEGER NOT NULL DEFAULT 100');
ensureColumn('upstream_app_candidates', 'nav_label', "TEXT NOT NULL DEFAULT ''");
ensureColumn('upstream_app_candidates', 'prompt_refine_enabled', 'INTEGER NOT NULL DEFAULT 1');
ensureColumn('tasks', 'input_file_path', "TEXT NOT NULL DEFAULT ''");
ensureColumn('tasks', 'input_file_name', "TEXT NOT NULL DEFAULT ''");
ensureColumn('tasks', 'input_mime_type', "TEXT NOT NULL DEFAULT ''");
ensureColumn('media_files', 'thumbnail_path', "TEXT NOT NULL DEFAULT ''");
ensureColumn('media_files', 'thumbnail_url', "TEXT NOT NULL DEFAULT ''");
seedDefaults();

const mimeTypes = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.png': 'image/png',
  '.webp': 'image/webp',
  '.svg': 'image/svg+xml',
  '.mp4': 'video/mp4',
  '.webm': 'video/webm',
  '.mov': 'video/quicktime'
};

function seedDefaults() {
  const modeCount = db.prepare('SELECT COUNT(*) AS count FROM mode_configs').get().count;
  if (modeCount === 0) {
    const insertMode = db.prepare(`
      INSERT INTO mode_configs
      (mode_key, label, subtitle, button_label, output_type, requires_upload, default_prompt, result_title, result_meta, image_url, enabled, sort_order)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
    `);
    [
      ['text-image', '文生图', '输入提示词，快速生成图片方案。', '生成图片', 'image', 0, '未来感玻璃温室，傍晚暖光，精致室内植物，电影感构图', '玻璃温室视觉方案', '文生图 · 1:1 · seed random', 'assets/text-to-image.jpg', 1],
      ['image-image', '图生图', '上传参考图，用提示词控制重绘方向。', '生成图片', 'image', 1, '保留人物姿态，改成高级赛博朋克棚拍风格，质感清晰', '人物写真风格重绘', '图生图 · 16:9 · strength 58', 'assets/image-to-image.jpg', 2],
      ['text-video', '文生视频', '描述镜头、运动和节奏，生成视频方案。', '生成视频', 'video', 0, '雨夜霓虹街道，无人车从镜头前驶过，低角度跟拍', '雨夜城市镜头', '文生视频 · 16:9 · 5s', 'assets/text-to-video.jpg', 3],
      ['image-video', '图生视频', '上传首帧或参考图，再生成动态效果。', '生成视频', 'video', 1, '让画面主体轻轻运动，镜头缓慢推进，保持真实材质', '纸鸟起飞动效', '图生视频 · 16:9 · 5s', 'assets/image-to-video.jpg', 4]
    ].forEach((item) => insertMode.run(...item));
  }

  const styleCount = db.prepare('SELECT COUNT(*) AS count FROM style_configs').get().count;
  if (styleCount === 0) {
    const insertStyle = db.prepare('INSERT INTO style_configs (style_key, label, prompt_prefix, enabled, sort_order) VALUES (?, ?, ?, 1, ?)');
    [
      ['', '默认', '', 0],
      ['CG', 'CG', 'CG风格', 1],
      ['anime', '动漫', '动漫风格', 2],
      ['realistic', '写实', '写实风格', 3],
      ['cinematic', '电影', '电影风格', 4]
    ].forEach((item) => insertStyle.run(...item));
  }

  const templateCount = db.prepare('SELECT COUNT(*) AS count FROM prompt_templates').get().count;
  if (templateCount === 0) {
    const insertTemplate = db.prepare('INSERT INTO prompt_templates (mode_key, title, prompt, enabled, sort_order) VALUES (?, ?, ?, 1, ?)');
    [
      ['text-image', '可爱小狗', '一只可爱的金毛幼犬坐在柔软的浅色毛毯上，圆润明亮的眼睛，蓬松干净的毛发，微微歪头看向镜头，背景是温暖自然光的居家客厅，浅景深，柔和色调，温馨治愈，高级宠物摄影，真实毛发细节，高清质感', 1],
      ['text-image', '高端产品海报', '一瓶高端护肤精华放置在湿润石材台面上，透明玻璃瓶身，精致金属瓶盖，背景有柔和水雾与植物阴影，冷暖光交织，商业广告构图，干净高级，产品边缘清晰，真实反射，极致细节', 2],
      ['text-image', '未来城市夜景', '未来感城市天际线，雨后街道反射霓虹灯光，高楼玻璃幕墙，低角度广角镜头，街面有轻微雾气和车灯光轨，电影感构图，冷暖色调对比，写实光影，细节丰富', 3],
      ['image-image', '给人物换背景', '保留人物主体、姿态、服装和面部特征不变，将背景替换为高级城市夜景露台，远处有柔和灯光和玻璃建筑，人物边缘自然融合，光线方向匹配，背景虚化，真实摄影质感', 1],
      ['image-image', '产品图换场景', '保留产品外观、比例和标识不变，将产品放置在干净高级的商业摄影场景中，石材台面，柔和侧光，轻微反射，背景极简，突出产品质感和细节', 2],
      ['image-image', '老照片修复增强', '保留原图人物身份和构图，修复模糊、噪点和划痕，提升清晰度和肤色自然度，补充真实细节，保持照片年代感，不过度美化', 3],
      ['text-video', '雨夜城市镜头', '雨夜霓虹城市街道，一辆无人车从镜头前缓慢驶过，低角度跟拍，地面有水面反射，车灯扫过镜头，轻微运动模糊，电影级光影，节奏稳定，5 秒视频', 1],
      ['text-video', '产品旋转展示', '高端产品在深色背景中缓慢旋转，柔和轮廓光勾勒边缘，镜头轻微推进，产品反射真实，画面干净高级，商业广告视频质感，5 秒循环', 2],
      ['text-video', '花朵绽放', '一朵白色花朵在清晨光线中缓慢绽放，背景有柔和绿色虚化，花瓣细节清晰，露珠反光自然，镜头稳定，温柔治愈氛围，5 秒视频', 3],
      ['image-video', '让人物动起来', '保留上传图片中的人物外观和构图，让人物轻微转头、眨眼，头发和衣服有自然微动，背景保持稳定，动作幅度小，真实自然，镜头不大幅移动', 1],
      ['image-video', '静物微动', '保留上传图片主体不变，让画面中的光影轻微流动，背景有微弱景深变化，主体边缘稳定，整体像高级广告短片，动作克制自然', 2],
      ['image-video', '给场景加镜头推进', '基于上传图片生成缓慢镜头推进效果，主体保持清晰，背景轻微视差，光线自然变化，画面稳定，不改变主体结构和身份', 3]
    ].forEach((item) => insertTemplate.run(...item));
  }

  const waitingTipCount = db.prepare('SELECT COUNT(*) AS count FROM waiting_tips').get().count;
  if (waitingTipCount === 0) {
    const insertWaitingTip = db.prepare('INSERT INTO waiting_tips (status_scope, output_scope, title, body, enabled, sort_order) VALUES (?, ?, ?, ?, 1, ?)');
    [
      ['preparing', 'all', '准备中', '系统正在整理提示词、上传文件和生成参数。\n如果上传了参考图，清晰主体和干净边缘会让结果更稳定。', 10],
      ['queued', 'all', '排队中', '任务已经进入队列，请不要重复提交同一任务。\n等待时可以检查提示词是否包含主体、场景、光线、镜头和风格。', 20],
      ['running', 'image', '图片生成中', '图片生成通常会先确定构图，再补充细节。\n如果想要更稳定的人物或产品，建议在提示词里写清楚保留哪些特征。', 30],
      ['running', 'video', '视频生成中', '视频生成比图片更慢，动作越复杂越容易增加等待时间。\n建议使用明确、克制的动作描述，例如缓慢转头、轻微推进、光影流动。', 40],
      ['downloading', 'all', '保存结果中', '上游已经返回结果，系统正在保存文件和生成预览。\n保存完成后可以在历史记录里查看参数、下载原图或视频。', 50]
    ].forEach((item) => insertWaitingTip.run(...item));
  }

  const providerCount = db.prepare('SELECT COUNT(*) AS count FROM providers').get().count;
  if (providerCount === 0) {
    const insertProvider = db.prepare('INSERT INTO providers (provider_key, type, name, base_url, model, enabled, timeout_ms) VALUES (?, ?, ?, ?, ?, ?, ?)');
    insertProvider.run('prompt-openai-compatible', 'prompt_refine', '提示词优化 Provider', 'https://grok.addevcloud.com/', 'grok-4.20-0309-non-reasoning', 0, 30000);
    insertProvider.run('comfyai', 'generation', 'ComfyAI 生成 Provider', 'https://comfyai.site', '', 0, 60000);
  }

  const upstreamAppCount = db.prepare('SELECT COUNT(*) AS count FROM upstream_apps').get().count;
  if (upstreamAppCount === 0) {
    const insertApp = db.prepare(`
      INSERT INTO upstream_apps (mode_key, provider_key, generate_id, app_id, generate_type, prompt_node_id, upload_node_id, enabled)
      VALUES (?, 'comfyai', ?, ?, ?, ?, ?, ?)
    `);
    [
      ['text-image', '8adfmbaw6goi', 'd67dFrgGq', '188', '28', '', 1],
      ['image-image', 'pmwh70dxijde', 'd67dFrgGq', '188', '44', '22', 1],
      ['text-video', 'vdcyl5kck376', 'd67dFrgGq', '188', '108', '', 0],
      ['image-video', 'aunhs34kluud', 'd67dFrgGq', '188', '117', '106', 0]
    ].forEach((item) => insertApp.run(...item));
  }

  const refineConfigCount = db.prepare('SELECT COUNT(*) AS count FROM prompt_refine_configs').get().count;
  if (refineConfigCount === 0) {
    db.prepare(`
      INSERT INTO prompt_refine_configs (id, provider_key, system_prompt, temperature, max_tokens, fallback_enabled, enabled)
      VALUES (1, ?, ?, ?, ?, 1, 1)
    `).run(
      'prompt-openai-compatible',
      [
        '你是 AI Creative Studio 的提示词优化助手。',
        '把用户输入改写成更适合文生图、图生图、文生视频、图生视频生成的中文提示词。',
        '要求：保留用户意图，不添加敏感或违规内容；根据模式补充主体、场景、镜头、光线、材质、风格、构图和细节；如果用户选择了风格，必须自然融入该风格；只输出优化后的提示词，不要解释。'
      ].join('\n'),
      0.4,
      900
    );
  }
}

function ensureColumn(tableName, columnName, definition) {
  const columns = db.prepare(`PRAGMA table_info(${tableName})`).all();
  if (!columns.some((column) => column.name === columnName)) {
    db.exec(`ALTER TABLE ${tableName} ADD COLUMN ${columnName} ${definition}`);
  }
}

function readPublicConfig() {
  const modes = db.prepare('SELECT * FROM mode_configs WHERE enabled = 1 ORDER BY sort_order, mode_key').all().map(mapMode);
  const styles = db.prepare('SELECT * FROM style_configs WHERE enabled = 1 ORDER BY sort_order, style_key').all().map(mapStyle);
  const templates = db.prepare('SELECT * FROM prompt_templates WHERE enabled = 1 ORDER BY scope_type, scope_id, sort_order, id').all().map(mapTemplate);
  const waitingTips = db.prepare('SELECT * FROM waiting_tips WHERE enabled = 1 ORDER BY status_scope, output_scope, sort_order, id').all().map(mapWaitingTip);
  const publicApps = db.prepare(`
    SELECT * FROM upstream_app_candidates
    WHERE public_enabled = 1
    ORDER BY public_sort_order, used_count DESC, updated_at DESC
  `).all().map(mapPublicApp);
  return { modes, styles, templates, waitingTips, publicApps };
}

function readAdminConfig() {
  return {
    ...readPublicConfig(),
    allModes: db.prepare('SELECT * FROM mode_configs ORDER BY sort_order, mode_key').all().map(mapMode),
    allStyles: db.prepare('SELECT * FROM style_configs ORDER BY sort_order, style_key').all().map(mapStyle),
    allTemplates: db.prepare('SELECT * FROM prompt_templates ORDER BY scope_type, scope_id, sort_order, id').all().map(mapTemplate),
    allWaitingTips: db.prepare('SELECT * FROM waiting_tips ORDER BY status_scope, output_scope, sort_order, id').all().map(mapWaitingTip),
    providers: db.prepare('SELECT * FROM providers ORDER BY id').all().map(mapProvider),
    upstreamApps: db.prepare('SELECT * FROM upstream_apps ORDER BY mode_key').all().map(mapUpstreamApp),
    upstreamAppCandidates: db.prepare('SELECT * FROM upstream_app_candidates ORDER BY adult_flag, used_count DESC, updated_at DESC LIMIT 80').all().map(mapUpstreamAppCandidate),
    recentTasks: db.prepare('SELECT * FROM tasks ORDER BY created_at DESC LIMIT 40').all().map(mapTask),
    opsStats: readOpsStats(),
    promptRefineConfig: mapPromptRefineConfig(db.prepare('SELECT * FROM prompt_refine_configs WHERE id = 1').get()),
    providerCalls: db.prepare('SELECT * FROM provider_calls ORDER BY id DESC LIMIT 40').all(),
    auditLogs: db.prepare('SELECT * FROM audit_logs ORDER BY id DESC LIMIT 40').all()
  };
}

function mapMode(row) {
  return {
    modeKey: row.mode_key,
    label: row.label,
    subtitle: row.subtitle,
    button: row.button_label,
    outputType: row.output_type,
    upload: Boolean(row.requires_upload),
    prompt: row.default_prompt,
    title: row.result_title,
    meta: row.result_meta,
    image: row.image_url,
    enabled: Boolean(row.enabled),
    sortOrder: row.sort_order
  };
}

function mapStyle(row) {
  return {
    styleKey: row.style_key,
    label: row.label,
    promptPrefix: row.prompt_prefix,
    enabled: Boolean(row.enabled),
    sortOrder: row.sort_order
  };
}

function mapTemplate(row) {
  return {
    id: row.id,
    modeKey: row.mode_key,
    scopeType: row.scope_type || 'mode',
    scopeId: row.scope_id || row.mode_key,
    name: row.title,
    title: row.title,
    prompt: row.prompt,
    enabled: Boolean(row.enabled),
    sortOrder: row.sort_order
  };
}

function mapWaitingTip(row) {
  return {
    id: row.id,
    statusScope: row.status_scope || 'all',
    outputScope: row.output_scope || 'all',
    title: row.title,
    body: row.body,
    enabled: Boolean(row.enabled),
    sortOrder: row.sort_order
  };
}

function parseJsonObject(value, fallback = {}) {
  if (!value) return fallback;
  if (typeof value === 'object' && !Array.isArray(value)) return value;
  try {
    const parsed = JSON.parse(String(value));
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : fallback;
  } catch {
    return fallback;
  }
}

function parseBoolean(value) {
  return value === true || value === 1 || String(value).toLowerCase() === 'true' || String(value) === '1';
}

function mapProvider(row) {
  return {
    id: row.id,
    providerKey: row.provider_key,
    type: row.type,
    name: row.name,
    baseUrl: row.base_url,
    model: row.model,
    enabled: Boolean(row.enabled),
    timeoutMs: row.timeout_ms
  };
}

function mapUpstreamApp(row) {
  return {
    modeKey: row.mode_key,
    providerKey: row.provider_key,
    generateId: row.generate_id,
    appId: row.app_id,
    generateType: row.generate_type,
    promptNodeId: row.prompt_node_id,
    uploadNodeId: row.upload_node_id,
    uploadSlots: parseJsonObject(row.upload_slots_json),
    uploadSlotsJson: row.upload_slots_json || '{}',
    enabled: Boolean(row.enabled)
  };
}

function appUploadTypeFromOption(row) {
  const optionSummary = parseJsonObject(row.option_summary_json, {});
  const uploadNode = Array.isArray(optionSummary.uploadNodes)
    ? optionSummary.uploadNodes.find((node) => String(node.nodeId) === String(row.upload_node_id)) || optionSummary.uploadNodes[0]
    : null;
  return String(uploadNode?.inputsType || '').toLowerCase().includes('video') ? 'video' : 'image';
}

function appOutputTypeFromSuggestedMode(suggestedMode) {
  return String(suggestedMode || '').includes('video') ? 'video' : 'image';
}

function appTemplateModeKey({ suggestedMode, uploadType, outputType }) {
  if (outputType === 'video' && uploadType === 'video') return 'video-video';
  return suggestedMode || (outputType === 'video' ? 'text-video' : uploadType === 'image' ? 'image-image' : 'text-image');
}

function mapUpstreamAppCandidate(row) {
  const uploadType = appUploadTypeFromOption(row);
  const outputType = appOutputTypeFromSuggestedMode(row.suggested_mode);
  return {
    generateId: row.generate_id,
    appId: row.app_id,
    generateType: row.generate_type,
    bizId: row.biz_id,
    name: row.name,
    coverUrl: row.cover_url,
    credits: row.credits,
    usedCount: row.used_count,
    promptNodeId: row.prompt_node_id,
    uploadNodeId: row.upload_node_id,
    suggestedMode: row.suggested_mode,
    uploadType,
    outputType,
    templateModeKey: appTemplateModeKey({ suggestedMode: row.suggested_mode, uploadType, outputType }),
    adultFlag: Boolean(row.adult_flag),
    optionSummary: JSON.parse(row.option_summary_json || '{}'),
    publicEnabled: Boolean(row.public_enabled),
    publicDescription: row.public_description || '',
    publicDoc: row.public_doc || '',
    publicSortOrder: row.public_sort_order || 0,
    navEnabled: Boolean(row.nav_enabled),
    navSortOrder: row.nav_sort_order || 100,
    navLabel: row.nav_label || '',
    promptRefineEnabled: row.prompt_refine_enabled !== 0,
    sourceQuery: row.source_query,
    updatedAt: row.updated_at
  };
}

function mapPublicApp(row) {
  const optionSummary = parseJsonObject(row.option_summary_json, {});
  const uploadNode = Array.isArray(optionSummary.uploadNodes)
    ? optionSummary.uploadNodes.find((node) => String(node.nodeId) === String(row.upload_node_id)) || optionSummary.uploadNodes[0]
    : null;
  const uploadType = String(uploadNode?.inputsType || '').toLowerCase().includes('video') ? 'video' : 'image';
  const outputType = appOutputTypeFromSuggestedMode(row.suggested_mode);
  return {
    generateId: row.generate_id,
    appId: row.app_id,
    generateType: row.generate_type,
    name: row.name,
    coverUrl: row.cover_url,
    suggestedMode: row.suggested_mode || (row.upload_node_id ? 'image-image' : 'text-image'),
    promptNodeId: row.prompt_node_id,
    uploadNodeId: row.upload_node_id,
    uploadType,
    templateModeKey: appTemplateModeKey({ suggestedMode: row.suggested_mode, uploadType, outputType }),
    description: row.public_description || row.name,
    doc: row.public_doc || '',
    navEnabled: Boolean(row.nav_enabled),
    navSortOrder: row.nav_sort_order || 100,
    navLabel: row.nav_label || row.name,
    promptRefineEnabled: row.prompt_refine_enabled !== 0,
    outputType,
    upload: Boolean(row.upload_node_id)
  };
}

function mapTask(row) {
  const timing = taskTiming(row);
  return {
    id: row.id,
    modeKey: row.mode_key,
    status: row.status,
    providerKey: row.provider_key,
    upstreamRequestId: row.upstream_request_id,
    promptOriginal: row.prompt_original,
    promptFinal: row.prompt_final,
    negativePrompt: row.negative_prompt,
    params: sanitizeTaskParams(parseJsonObject(row.params_json, {})),
    inputFileName: row.input_file_name,
    inputMimeType: row.input_mime_type,
    outputUrl: row.output_url,
    outputType: row.output_type,
    errorCode: row.error_code,
    errorMessage: row.error_message,
    creditsDeduct: row.credits_deduct,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    finishedAt: row.finished_at,
    elapsedSeconds: timing.elapsedSeconds,
    durationSeconds: timing.durationSeconds,
    canCancel: isActiveStatus(row.status)
  };
}

function sanitizeTaskParams(params) {
  const next = parseJsonObject(params, {});
  if (next.uploads && typeof next.uploads === 'object') {
    next.uploads = Object.fromEntries(
      Object.entries(next.uploads).map(([slotKey, upload]) => [
        slotKey,
        {
          slotKey: upload?.slotKey || slotKey,
          label: upload?.label || uploadSlotLabels[slotKey] || slotKey,
          filename: upload?.filename || '',
          originalName: upload?.originalName || '',
          mimeType: upload?.mimeType || '',
          size: upload?.size || 0
        }
      ])
    );
  }
  return next;
}

function taskMedia(taskId) {
  return db.prepare('SELECT public_url, thumbnail_url, mime_type, size_bytes FROM media_files WHERE task_id = ? ORDER BY id').all(taskId);
}

function mapTaskWithMedia(row) {
  return {
    ...mapTask(row),
    media: taskMedia(row.id)
  };
}

function queryTasksFromParams(params, limitDefault = 40) {
  const clauses = [];
  const values = [];
  const status = String(params.get('status') || '').trim();
  const modeKey = String(params.get('modeKey') || '').trim();
  const outputType = String(params.get('outputType') || '').trim();
  const errorCode = String(params.get('errorCode') || '').trim();
  const search = String(params.get('q') || '').trim();
  if (status) {
    clauses.push('status = ?');
    values.push(status);
  }
  if (modeKey) {
    clauses.push('mode_key = ?');
    values.push(modeKey);
  }
  if (outputType) {
    clauses.push('output_type = ?');
    values.push(outputType);
  }
  if (errorCode) {
    clauses.push('error_code = ?');
    values.push(errorCode);
  }
  if (search) {
    clauses.push('(id LIKE ? OR upstream_request_id LIKE ? OR prompt_original LIKE ? OR prompt_final LIKE ?)');
    values.push(`%${search}%`, `%${search}%`, `%${search}%`, `%${search}%`);
  }
  const limit = Math.min(Math.max(Number(params.get('limit') || limitDefault), 1), 200);
  values.push(limit);
  return db.prepare(`
    SELECT *
    FROM tasks
    ${clauses.length ? `WHERE ${clauses.join(' AND ')}` : ''}
    ORDER BY created_at DESC
    LIMIT ?
  `).all(...values);
}

function readOpsStats() {
  const rows = db.prepare(`
    SELECT status, COUNT(*) AS count
    FROM tasks
    WHERE created_at >= datetime('now', '-24 hours')
    GROUP BY status
  `).all();
  const byStatus = Object.fromEntries(rows.map((row) => [row.status, row.count]));
  const total = rows.reduce((sum, row) => sum + Number(row.count || 0), 0);
  const succeeded = Number(byStatus.succeeded || 0);
  const failed = Number(byStatus.failed || 0);
  const active = Number(byStatus.created || 0) + Number(byStatus.validating || 0) + Number(byStatus.submitted || 0) + Number(byStatus.queued || 0) + Number(byStatus.running || 0) + Number(byStatus.downloading || 0);
  const errors = db.prepare(`
    SELECT COALESCE(NULLIF(error_code, ''), 'none') AS code, COUNT(*) AS count
    FROM tasks
    WHERE created_at >= datetime('now', '-24 hours') AND status = 'failed'
    GROUP BY code
    ORDER BY count DESC
    LIMIT 8
  `).all();
  const avg = db.prepare(`
    SELECT AVG((julianday(COALESCE(finished_at, updated_at)) - julianday(created_at)) * 86400.0) AS seconds
    FROM tasks
    WHERE created_at >= datetime('now', '-24 hours') AND status IN ('succeeded', 'failed')
  `).get();
  const avgByType = db.prepare(`
    SELECT output_type AS outputType, AVG((julianday(COALESCE(finished_at, updated_at)) - julianday(created_at)) * 86400.0) AS seconds
    FROM tasks
    WHERE created_at >= datetime('now', '-24 hours') AND status IN ('succeeded', 'failed')
    GROUP BY output_type
  `).all();
  const slowest = db.prepare(`
    SELECT id, mode_key, output_type, status, CAST((julianday(COALESCE(finished_at, updated_at)) - julianday(created_at)) * 86400.0 AS INTEGER) AS seconds
    FROM tasks
    WHERE created_at >= datetime('now', '-24 hours') AND status IN ('succeeded', 'failed')
    ORDER BY seconds DESC
    LIMIT 5
  `).all();
  return {
    total24h: total,
    succeeded24h: succeeded,
    failed24h: failed,
    active,
    successRate24h: total ? Math.round((succeeded / total) * 100) : 0,
    avgDurationSeconds: Math.round(Number(avg?.seconds || 0)),
    avgByType: Object.fromEntries(avgByType.map((row) => [row.outputType || 'unknown', Math.round(Number(row.seconds || 0))])),
    slowest,
    localQueue: {
      pending: taskQueue.length,
      activeImage: activeByType.image,
      activeVideo: activeByType.video,
      imageConcurrency: imageTaskConcurrency,
      videoConcurrency: videoTaskConcurrency
    },
    errors
  };
}

function parseSqliteTime(value) {
  if (!value) return null;
  const date = new Date(`${String(value).replace(' ', 'T')}Z`);
  return Number.isNaN(date.getTime()) ? null : date;
}

function secondsBetween(startValue, endValue) {
  const start = parseSqliteTime(startValue);
  const end = parseSqliteTime(endValue);
  if (!start || !end) return 0;
  return Math.max(0, Math.round((end.getTime() - start.getTime()) / 1000));
}

function isActiveStatus(status) {
  return ['created', 'validating', 'submitted', 'queued', 'running', 'downloading'].includes(String(status || ''));
}

function taskTiming(row) {
  return {
    elapsedSeconds: secondsBetween(row.created_at, row.finished_at || new Date().toISOString().slice(0, 19).replace('T', ' ')),
    durationSeconds: row.finished_at ? secondsBetween(row.created_at, row.finished_at) : null
  };
}

function mapPromptRefineConfig(row) {
  if (!row) return null;
  return {
    providerKey: row.provider_key,
    systemPrompt: row.system_prompt,
    temperature: row.temperature,
    maxTokens: row.max_tokens,
    fallbackEnabled: Boolean(row.fallback_enabled),
    enabled: Boolean(row.enabled)
  };
}

function safeEqual(a, b) {
  const left = Buffer.from(String(a));
  const right = Buffer.from(String(b));
  return left.length === right.length && timingSafeEqual(left, right);
}

function sendJson(res, status, payload) {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
    'x-content-type-options': 'nosniff',
    'content-length': Buffer.byteLength(body)
  });
  res.end(body);
}

async function readBody(req) {
  let body = '';
  for await (const chunk of req) body += chunk;
  if (!body) return {};
  return JSON.parse(body);
}

async function readRawBody(req) {
  const chunks = [];
  for await (const chunk of req) chunks.push(Buffer.from(chunk));
  return Buffer.concat(chunks);
}

function parseContentDisposition(value = '') {
  const result = {};
  value.split(';').forEach((part) => {
    const [rawKey, ...rest] = part.trim().split('=');
    if (!rest.length) return;
    result[rawKey] = rest.join('=').replace(/^"|"$/g, '');
  });
  return result;
}

async function readMultipartBody(req) {
  const contentType = req.headers['content-type'] || '';
  const boundaryMatch = contentType.match(/boundary=(?:"([^"]+)"|([^;]+))/i);
  if (!boundaryMatch) {
    const error = new Error('missing_multipart_boundary');
    error.status = 400;
    throw error;
  }

  const boundary = Buffer.from(`--${boundaryMatch[1] || boundaryMatch[2]}`);
  const raw = await readRawBody(req);
  const fields = {};
  const files = {};
  let offset = raw.indexOf(boundary);

  while (offset !== -1) {
    let partStart = offset + boundary.length;
    if (raw.slice(partStart, partStart + 2).toString() === '--') break;
    if (raw.slice(partStart, partStart + 2).toString() === '\r\n') partStart += 2;
    const nextBoundary = raw.indexOf(boundary, partStart);
    if (nextBoundary === -1) break;

    let part = raw.slice(partStart, nextBoundary);
    if (part.slice(-2).toString() === '\r\n') part = part.slice(0, -2);
    const headerEnd = part.indexOf(Buffer.from('\r\n\r\n'));
    if (headerEnd !== -1) {
      const headerText = part.slice(0, headerEnd).toString('utf8');
      const content = part.slice(headerEnd + 4);
      const headers = Object.fromEntries(
        headerText.split('\r\n').map((line) => {
          const index = line.indexOf(':');
          return index === -1 ? ['', ''] : [line.slice(0, index).toLowerCase(), line.slice(index + 1).trim()];
        })
      );
      const disposition = parseContentDisposition(headers['content-disposition']);
      if (disposition.name) {
        if (disposition.filename) {
          files[disposition.name] = {
            filename: path.basename(disposition.filename),
            mimeType: headers['content-type'] || 'application/octet-stream',
            buffer: content
          };
        } else {
          fields[disposition.name] = content.toString('utf8');
        }
      }
    }
    offset = nextBoundary;
  }

  return { fields, files };
}

function requireAdmin(req, res) {
  const auth = req.headers.authorization || '';
  const token = auth.startsWith('Bearer ') ? auth.slice(7) : '';
  if (token && sessions.has(token)) return sessions.get(token);
  sendJson(res, 401, { error: 'unauthorized' });
  return null;
}

function publicAccessEnabled() {
  return Boolean(publicAccessKey);
}

function requirePublicAccess(req, res) {
  if (!publicAccessEnabled()) return true;
  const token = req.headers['x-studio-token'] || req.headers['x-access-token'] || '';
  if (token && publicSessions.has(String(token))) return true;
  sendJson(res, 401, { error: 'access_required' });
  return false;
}

function audit(actor, action, targetType, targetId, diff = {}) {
  db.prepare('INSERT INTO audit_logs (actor, action, target_type, target_id, diff_json) VALUES (?, ?, ?, ?, ?)').run(
    actor,
    action,
    targetType,
    String(targetId),
    JSON.stringify(diff)
  );
}

function logProviderCall({ providerKey, operation, status, statusCode = null, durationMs, errorCode = '', promptChars = 0 }) {
  db.prepare(`
    INSERT INTO provider_calls (provider_key, operation, status, status_code, duration_ms, error_code, prompt_chars)
    VALUES (?, ?, ?, ?, ?, ?, ?)
  `).run(providerKey, operation, status, statusCode, durationMs, errorCode, promptChars);
}

function truncateDeep(value, maxLength = 4000) {
  if (typeof value === 'string') return value.length > maxLength ? `${value.slice(0, maxLength)}...` : value;
  if (Array.isArray(value)) return value.map((item) => truncateDeep(item, maxLength));
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, truncateDeep(item, maxLength)]));
  }
  return value;
}

function addTaskDebugLog(taskId, stage, direction, payload = {}) {
  if (!taskId) return;
  db.prepare(`
    INSERT INTO task_debug_logs (task_id, stage, direction, payload_json)
    VALUES (?, ?, ?, ?)
  `).run(taskId, stage, direction, JSON.stringify(truncateDeep(payload)));
}

async function listFilesRecursive(relativeDir) {
  const absoluteDir = path.join(rootDir, relativeDir);
  const result = [];
  async function walk(currentDir) {
    let entries = [];
    try {
      entries = await readdir(currentDir, { withFileTypes: true });
    } catch {
      return;
    }
    for (const entry of entries) {
      const absolutePath = path.join(currentDir, entry.name);
      if (entry.isDirectory()) {
        await walk(absolutePath);
        continue;
      }
      if (!entry.isFile()) continue;
      const fileStat = await stat(absolutePath).catch(() => null);
      if (!fileStat) continue;
      result.push({
        absolutePath,
        relativePath: path.relative(rootDir, absolutePath),
        sizeBytes: fileStat.size,
        mtimeMs: fileStat.mtimeMs
      });
    }
  }
  await walk(absoluteDir);
  return result;
}

async function readStorageStats() {
  const [generatedFiles, uploadFiles] = await Promise.all([
    listFilesRecursive('generated'),
    listFilesRecursive('uploads')
  ]);
  const sum = (files) => files.reduce((total, file) => total + Number(file.sizeBytes || 0), 0);
  return {
    generated: { files: generatedFiles.length, sizeBytes: sum(generatedFiles) },
    uploads: { files: uploadFiles.length, sizeBytes: sum(uploadFiles) },
    total: { files: generatedFiles.length + uploadFiles.length, sizeBytes: sum(generatedFiles) + sum(uploadFiles) }
  };
}

async function cleanupStorage({ olderThanDays = 30, includeUploads = true, includeGenerated = true }) {
  const cutoffMs = Date.now() - Math.max(1, Number(olderThanDays || 30)) * 86400 * 1000;
  const targets = [];
  if (includeGenerated) targets.push(...(await listFilesRecursive('generated')));
  if (includeUploads) targets.push(...(await listFilesRecursive('uploads')));
  const deleted = [];
  for (const file of targets) {
    if (file.mtimeMs > cutoffMs) continue;
    await unlink(file.absolutePath).catch(() => {});
    deleted.push(file);
  }
  if (deleted.length) {
    const paths = deleted.map((file) => file.relativePath);
    for (const publicUrl of paths.filter((item) => item.startsWith('generated/')).map((item) => `/${item}`)) {
      db.prepare('DELETE FROM media_files WHERE public_url = ?').run(publicUrl);
    }
  }
  return {
    deletedFiles: deleted.length,
    deletedBytes: deleted.reduce((total, file) => total + Number(file.sizeBytes || 0), 0)
  };
}

function exportConfigSnapshot() {
  return {
    exportedAt: new Date().toISOString(),
    version: 'v8',
    modeConfigs: db.prepare('SELECT * FROM mode_configs ORDER BY sort_order, mode_key').all(),
    styleConfigs: db.prepare('SELECT * FROM style_configs ORDER BY sort_order, style_key').all(),
    promptTemplates: db.prepare('SELECT * FROM prompt_templates ORDER BY mode_key, sort_order, id').all(),
    waitingTips: db.prepare('SELECT * FROM waiting_tips ORDER BY status_scope, output_scope, sort_order, id').all(),
    providers: db.prepare('SELECT id, provider_key, type, name, base_url, model, enabled, timeout_ms, updated_at FROM providers ORDER BY id').all(),
    promptRefineConfig: db.prepare('SELECT * FROM prompt_refine_configs WHERE id = 1').get(),
    upstreamApps: db.prepare('SELECT * FROM upstream_apps ORDER BY mode_key').all()
  };
}

function developerHandoffMarkdown() {
  return String.raw`# AI Creative Studio 开发交接文档

更新时间：2026-06-16
项目目录：/root/ai-creative-studio
当前公网端口：8088

## 1. 项目边界

这是独立项目 AI Creative Studio，不属于 Grok、Browser Worker、CLIProxyAPI，也不使用 /root/.paseo/worktrees 作为项目目录。

禁止修改的相邻项目：
- /root/grok2api-v1.4.3
- /root/grok2api-staging
- /root/grok-browser-worker-console
- /root/CLIProxyAPI
- /root/.paseo/worktrees/*

核心目标：
- 文生图
- 图生图
- 文生视频
- 图生视频
- 前台应用创作
- 后台配置、任务排障、媒体管理和运营运维可视化

## 2. 当前运行状态

当前服务：
- URL: http://206.119.172.93:8088/
- 后台: http://206.119.172.93:8088/admin.html
- 健康检查: GET /api/health
- PID 文件: data/server.pid
- 日志文件: data/server.log

停止命令：
kill "$(cat data/server.pid)"

当前启动方式是 setsid 启动的测试服务，不是长期 systemd 服务。长期部署前需要使用 deploy/ 下的模板并记录服务名、环境变量来源、日志路径和回滚命令。

## 3. 主要文件

- server.js：Node 后端，包含 API、SQLite、ComfyAI 接入、任务队列、静态文件服务。
- index.html：前台创作台。
- admin.html：管理后台。
- task.html：历史任务详情页。
- 开发交接文档：仅通过后台 /api/admin/developer-doc 加载，不提供公开 HTML 页面。
- data/app.db：SQLite 数据库。
- data/server.log：服务日志。
- generated/：本地生成结果和缩略图。
- uploads/：用户上传文件。
- deploy/：长期部署模板。
- docs/api-source.txt：上游接口原始文档。
- docs/project-brief.md：项目早期说明。

## 4. 运行依赖

Node:
- Node.js >= 22
- 使用 node:sqlite，所以必须是支持 experimental sqlite 的 Node 版本。

npm dependencies:
- sharp：图片缩略图。
- ffmpeg-static：视频缩略图。

安装：
npm install

语法检查：
node --check server.js

前端脚本检查：
node - <<'NODE'
const fs = require('fs');
for (const file of ['index.html','admin.html','task.html']) {
  const html = fs.readFileSync(file, 'utf8');
  const scripts = [...html.matchAll(/<script[^>]*>([\s\S]*?)<\/script>/gi)].map(m => m[1]);
  for (const script of scripts) new Function(script);
}
console.log('scripts ok');
NODE

## 5. 环境变量

必需或常用环境变量：
- HOST：默认 0.0.0.0
- PORT：默认 8088
- ADMIN_USERNAME：后台用户名
- ADMIN_PASSWORD：后台密码
- PUBLIC_ACCESS_KEY：前台访问码
- PROMPT_PROVIDER_BASE_URL：提示词优化 provider base url
- PROMPT_PROVIDER_MODEL：提示词优化模型
- PROMPT_PROVIDER_API_KEY：提示词优化密钥
- UPSTREAM_USER_ID：ComfyAI 用户名
- UPSTREAM_PASSWORD：ComfyAI 密码
- IMAGE_TASK_CONCURRENCY：图片任务本地并发，默认 2
- VIDEO_TASK_CONCURRENCY：视频任务本地并发，默认 1
- COMFY_SUBMIT_TIMEOUT_MS：提交 ComfyAI 任务超时，默认 120000

安全要求：
- 不要把 API key、上游账号密码、访问码写进 git。
- 不要把 token、密码、密钥写进前端、产品文档、数据库调试日志。
- 后台配置导出不能包含真实密钥。

## 6. 后端架构

server.js 当前是单文件 Node 服务，职责包括：
- 静态文件服务
- 前台访问码登录
- 后台登录和后台 API
- SQLite 初始化和迁移
- 配置读取
- 提示词优化 OpenAI 兼容调用
- ComfyAI 登录、option 查询、任务提交、轮询、下载结果
- 本地任务队列和并发控制
- 图片/视频缩略图
- 历史、详情、重试、取消、删除
- 调试日志和审计日志

未来拆分建议：
- routes/public.js：前台 API
- routes/admin.js：后台 API
- services/comfy-provider.js：ComfyAI provider
- services/task-runner.js：任务队列和轮询
- services/media-store.js：上传、下载、缩略图、删除
- services/prompt-refine.js：提示词优化
- db/schema.js：SQLite schema 和迁移
- config/env.js：环境变量校验

## 7. 数据库核心表

mode_configs：
- 前台基础模式配置。
- 控制文生图、图生图、文生视频、图生视频是否展示、标题、按钮、默认提示词、上传要求。

style_configs：
- 风格配置。
- style_key、label、prompt_prefix、enabled、sort_order。
- 默认空 style_key 是前台占位，不建议删除。

prompt_templates：
- 提示词模板。
- 按 mode_key 区分不同模式。
- 后台支持新建、编辑、启用、停用、删除。

providers：
- 第三方 provider 配置。
- 当前主要用于 prompt_refine。

prompt_refine_configs：
- AI 修正提示词系统提示词、provider key、temperature、max tokens、fallback。

upstream_apps：
- 四个基础模式到 ComfyAI 应用的映射。
- 包含 generate_id、app_id、generate_type、prompt_node_id、upload_node_id、upload_slots_json、enabled。

upstream_app_candidates：
- ComfyAI 广场扫描出的候选应用。
- 包含 option_summary_json、public_enabled、public_description、public_doc、public_sort_order。
- 前台“应用”页签读取 public_enabled=1 的应用。

tasks：
- 本地任务主表。
- 保存 mode_key、status、upstream_request_id、prompt_original、prompt_final、params_json、input_file_path、output_url、output_type、error_code、finished_at。

task_events：
- 任务状态事件表。
- 记录每次状态变化。

task_debug_logs：
- 任务调试日志。
- 记录 option、submit、poll、error 等阶段的请求和响应摘要。

media_files：
- 本地生成媒体表。
- 保存 public_url、thumbnail_url、local_path、thumbnail_path、mime_type、size_bytes。

provider_calls：
- 提示词优化 provider 调用摘要。

audit_logs：
- 后台操作审计。

## 8. 任务状态机

活跃状态：
- created
- validating
- queued
- submitted
- running
- downloading

终态：
- succeeded
- failed
- cancelled
- expired

前台展示：
- created / validating：准备中
- queued / submitted：排队中
- running：生成中
- downloading：保存中
- succeeded：已完成
- failed：生成失败
- cancelled：已取消

取消规则：
- 活跃任务可取消。
- 如果任务已经提交到上游，本地会停止轮询，但上游可能继续运行并可能扣费。

删除规则：
- 非活跃任务可删除。
- 删除会清理 tasks、task_events、task_debug_logs、media_files、本地生成文件、缩略图和该任务上传文件。
- 活跃任务必须先取消再删除。

## 9. ComfyAI 接入链路

上游调用流程：
1. POST /cf/api/login 获取 token。
2. GET /cf/recipes/option?generateId=... 查询应用 option。
3. 根据 prompt_node_id 写入提示词。
4. 根据 upload_node_id 或 upload_slots_json 写入上传节点。
5. 对 Select、Switch、I_Seed、Number 填默认值。
6. POST /cf/comfy/submit 提交任务，data 字段为 JSON blob，上传文件字段名为 node_id。
7. GET /cf/get/comfyimage 轮询 requestId。
8. finished 后下载 images 字段里的图片或视频到 generated/。
9. 生成缩略图并写入 media_files。

注意：
- ImageUpload 和 VideoUpload 必须区分。
- 前台应用会根据 option_summary_json 判断 uploadType。
- 视频应用如果要求 VideoUpload，前台应展示视频上传，不应把图片传入该节点。

## 10. 前台功能

index.html 主要功能：
- 顶部模式切换：文生图、图生图、文生视频、图生视频、应用。
- 提示词模板下拉位于提示词输入框上方左侧。
- 风格下拉位于 AI 修正提示词之前。
- AI 修正提示词调用 /api/prompts/refine。
- 高级设置包含负向提示词、Seed、风格强度。
- 图生图支持单图/多图，多图槽位为主图、参考图、背景图、遮罩图。
- 应用页签读取后台上架应用，按应用说明展示创作入口。
- 生成区支持左右切换历史作品。
- 视频默认展示缩略图，点击播放后加载视频。
- 下载按钮使用 ?download=1 强制附件下载。
- 历史卡片支持删除，任务详情页也支持删除。

task.html 任务详情：
- 展示主图或视频。
- 多媒体任务展示缩略图，点击缩略图切换主预览。
- 当前选中的图片或视频可下载。
- 展示任务参数、提示词、负向提示词、完整 JSON。

## 11. 后台功能

admin.html 主要功能：
- 模式配置：编辑基础模式。
- 风格配置：新建、编辑、启用、停用、删除。
- 提示词模板：新建、编辑、启用、停用、删除。
- Provider：配置提示词 provider。
- 提示词优化：配置系统提示词、temperature、max tokens、fallback。
- 生成配置：配置基础模式使用的上游应用。
- 应用发现：扫描 ComfyAI 广场应用，解析 option，应用到基础模式或上架到前台。
- 任务：查看运营概览、队列指标、存储统计、任务列表、任务调试日志。
- 审计：查看后台操作记录。
- 开发交接：后台鉴权后加载本文档。

前台应用上架：
- upstream_app_candidates.public_enabled 控制是否展示。
- public_description 用作前台应用标题/说明。
- public_doc 是后续应用说明文档。
- public_sort_order 控制排序。

## 12. 静态媒体和缓存

本地生成文件：
- /generated/...
- /generated/thumbs/...

上传文件：
- /uploads/...

静态文件服务：
- generated/uploads/assets 返回 Cache-Control: public, max-age=31536000, immutable。
- 视频支持 Accept-Ranges: bytes。
- Range 请求返回 206 Partial Content。
- ?download=1 返回 Content-Disposition: attachment，并使用 no-store。

这解决两个问题：
- 视频重复播放不应每次完整重新加载。
- 视频点击下载不会只打开播放器。

## 13. 当前已知边界

1. 当前仍是单文件后端，后续应拆服务模块。
2. 当前任务队列是内存队列，已做重启恢复，但生产建议持久化队列。
3. 当前用户体系只有前台访问码和后台账号密码，未接正式用户权限。
4. 当前内容安全主要依赖上游和后台上架控制，未做完整审核。
5. 当前前台应用不是完整动态 option 表单，只支持核心提示词和主上传。
6. Model_Select 需要模型仓库接口，目前未完整渲染。
7. 本地文件存储适合当前测试，生产建议迁移对象存储或持久盘。
8. SQLite 适合当前单机阶段，多用户高并发时需要评估 Postgres。

## 14. 开发检查清单

每次改动后至少执行：
- node --check server.js
- 前端脚本 new Function 检查
- curl /api/health

涉及前台配置：
- 用前台访问码登录后检查 /api/public/config。
- 确认隐藏应用不再返回。
- 确认新增风格/模板前台可见。

涉及任务：
- 创建任务后检查 tasks、task_events。
- 后台调试日志能看到 option、submit、poll。
- 失败任务要有 error_code 和 error_message。

涉及媒体：
- 图片/视频保存到 generated/。
- 缩略图保存到 generated/thumbs/。
- 下载 URL 带 ?download=1 返回 attachment。
- 视频 Range 请求返回 206。
- 删除任务后文件和 DB 记录都清理。

涉及安全：
- 不把密钥写进前端。
- 不把密钥写进文档。
- 不把 token/password 写进调试日志。
- 不提交 uploads/generated/data/app.db。

## 15. 交接给下一位开发的优先级

P0：
- 保持当前真实生成链路稳定。
- 修复影响用户生成、下载、历史、删除的问题。
- 保护密钥和后台文档不公开。

P1：
- 应用动态参数表单。
- 用户体系和权限。
- 额度与成本统计。
- 内容安全审核。
- 对象存储。

P2：
- 后端模块化。
- 配置版本和回滚。
- 持久化队列。
- 多 provider 策略。
- 更完整的数据报表。`;
}

function normalizeBaseUrl(baseUrl) {
  return String(baseUrl || '').replace(/\/+$/, '');
}

function buildPromptRefineUserMessage({ modeKey, modeLabel, styleKey, styleLabel, stylePrompt, prompt, negativePrompt }) {
  return [
    `生成模式：${modeLabel || modeKey || '未指定'}`,
    `风格：${styleLabel || styleKey || '默认'}`,
    stylePrompt ? `风格提示词片段：${stylePrompt}` : '',
    negativePrompt ? `负向提示词：${negativePrompt}` : '',
    `用户原始提示词：${prompt}`
  ]
    .filter(Boolean)
    .join('\n');
}

function buildLocalRefinedPrompt({ modeKey, stylePrompt, prompt }) {
  const stylePrefix = stylePrompt ? `${stylePrompt}，` : '';
  const modeSuffixMap = {
    'text-image': '主体明确，场景层次丰富，构图完整，光线方向清晰，材质细节精致，色调统一，高级氛围，写实光影，高清细节',
    'image-image': '保留参考图主体身份、姿态和核心结构，优化背景与光影，边缘融合自然，质感清晰，细节增强，不过度改变原图特征',
    'text-video': '镜头运动稳定，节奏自然，主体动作连贯，光影逐渐变化，画面有电影感，5 秒短视频，真实运动模糊',
    'image-video': '保留首帧主体结构和身份，加入轻微自然运动，镜头缓慢推进，背景稳定，光影柔和变化，动作幅度克制'
  };

  if (prompt === '未来感玻璃温室，傍晚暖光，精致室内植物，电影感构图') {
    return `${stylePrefix}未来感玻璃温室，透明弧形玻璃穹顶与极简金属框架，室内陈列着精致奢华的植物，包括大型龟背竹、垂吊的鹿角蕨、空气凤梨和罕见多肉，植物排列富有设计感，傍晚温暖的橙金色夕阳从玻璃顶斜洒而入，光线穿过玻璃形成柔和光斑与光影，空气中微微的湿润雾气，电影感构图，广角镜头，戏剧性光影，景深虚化，高级氛围，冷暖色调对比，极致细节，写实光影，电影级渲染`;
  }

  return `${stylePrefix}${prompt}，${modeSuffixMap[modeKey] || modeSuffixMap['text-image']}，生成质量高，画面干净，无水印`;
}

function cleanRefinedPrompt(text) {
  return String(text || '')
    .split(/\n+/)
    .filter((line) => !/^\s*(negative\s*prompt|负向提示词|negative)\s*[:：]/i.test(line))
    .join('，')
    .replace(/，{2,}/g, '，')
    .trim();
}

function titleFromPrompt(prompt, fallback = '作品') {
  const text = String(prompt || '').replace(/\s+/g, '').trim();
  return Array.from(text || fallback).slice(0, 10).join('');
}

function createTaskId() {
  return `task_${Date.now().toString(36)}_${randomBytes(4).toString('hex')}`;
}

function setTaskStatus(taskId, toStatus, message = '', patch = {}) {
  const current = db.prepare('SELECT status FROM tasks WHERE id = ?').get(taskId);
  const fromStatus = current?.status || '';
  if (['succeeded', 'failed', 'cancelled', 'expired'].includes(fromStatus) && fromStatus !== toStatus) return;
  const fields = ['status = ?', 'updated_at = CURRENT_TIMESTAMP'];
  const values = [toStatus];

  for (const [key, value] of Object.entries(patch)) {
    fields.push(`${key} = ?`);
    values.push(value);
  }
  if (['succeeded', 'failed', 'cancelled', 'expired'].includes(toStatus)) {
    fields.push('finished_at = CURRENT_TIMESTAMP');
  }

  values.push(taskId);
  db.prepare(`UPDATE tasks SET ${fields.join(', ')} WHERE id = ?`).run(...values);
  db.prepare('INSERT INTO task_events (task_id, from_status, to_status, message) VALUES (?, ?, ?, ?)').run(taskId, fromStatus, toStatus, message);
}

function taskOutputType(task) {
  return task?.output_type || (String(task?.mode_key || '').includes('video') ? 'video' : 'image');
}

function taskConcurrencyLimit(outputType) {
  return outputType === 'video' ? videoTaskConcurrency : imageTaskConcurrency;
}

function canStartQueuedItem(item) {
  return activeByType[item.outputType] < taskConcurrencyLimit(item.outputType);
}

function removeQueuedTask(taskId) {
  const index = taskQueue.findIndex((item) => item.taskId === taskId);
  if (index >= 0) taskQueue.splice(index, 1);
}

async function unlinkProjectFile(filePath) {
  if (!filePath) return false;
  const absolutePath = path.resolve(String(filePath).startsWith('/') ? String(filePath) : path.join(rootDir, String(filePath).replace(/^\/+/, '')));
  const allowedRoots = [path.join(rootDir, 'generated'), path.join(rootDir, 'uploads')].map((item) => `${path.resolve(item)}${path.sep}`);
  if (!allowedRoots.some((allowedRoot) => `${absolutePath}${path.sep}`.startsWith(allowedRoot) || absolutePath.startsWith(allowedRoot))) return false;
  await unlink(absolutePath).catch(() => {});
  return true;
}

function uploadPathsFromParams(paramsJson) {
  const params = parseJsonObject(paramsJson, {});
  const uploads = params.uploads && typeof params.uploads === 'object' ? params.uploads : {};
  return Object.values(uploads)
    .map((upload) => upload?.path)
    .filter(Boolean);
}

async function deleteTask(taskId, actor = 'user') {
  const task = db.prepare('SELECT * FROM tasks WHERE id = ?').get(taskId);
  if (!task) return { status: 404, payload: { error: 'task_not_found' } };
  if (isActiveStatus(task.status)) return { status: 409, payload: { error: 'task_active_cancel_first', task: mapTask(task) } };

  const mediaRows = db.prepare('SELECT * FROM media_files WHERE task_id = ?').all(taskId);
  const filePaths = new Set([
    ...mediaRows.flatMap((media) => [media.local_path, media.thumbnail_path]),
    task.input_file_path,
    ...uploadPathsFromParams(task.params_json)
  ].filter(Boolean));

  let deletedFiles = 0;
  for (const filePath of filePaths) {
    if (await unlinkProjectFile(filePath)) deletedFiles += 1;
  }

  db.prepare('DELETE FROM media_files WHERE task_id = ?').run(taskId);
  db.prepare('DELETE FROM task_debug_logs WHERE task_id = ?').run(taskId);
  db.prepare('DELETE FROM task_events WHERE task_id = ?').run(taskId);
  db.prepare('DELETE FROM tasks WHERE id = ?').run(taskId);
  audit(actor, 'delete', 'task', taskId, {
    status: task.status,
    mediaCount: mediaRows.length,
    deletedFiles
  });
  return { status: 200, payload: { ok: true, deletedTaskId: taskId, deletedFiles } };
}

function runTaskQueue() {
  for (let index = 0; index < taskQueue.length; index += 1) {
    const item = taskQueue[index];
    const task = db.prepare('SELECT status FROM tasks WHERE id = ?').get(item.taskId);
    if (!task || task.status === 'cancelled') {
      taskQueue.splice(index, 1);
      index -= 1;
      continue;
    }
    if (activeTaskIds.has(item.taskId) || !canStartQueuedItem(item)) continue;

    taskQueue.splice(index, 1);
    index -= 1;
    activeTaskIds.add(item.taskId);
    activeByType[item.outputType] += 1;
    item.runner()
      .catch((error) => {
        const current = db.prepare('SELECT status FROM tasks WHERE id = ?').get(item.taskId);
        if (current?.status !== 'cancelled') {
          addTaskDebugLog(item.taskId, 'error', 'internal', {
            code: error.code || 'TASK_RUNNER_FAILED',
            message: error.message || 'task_runner_failed',
            detail: error.detail || ''
          });
          setTaskStatus(item.taskId, 'failed', error.message || 'task_runner_failed', {
            error_code: error.code || 'TASK_RUNNER_FAILED',
            error_message: error.detail || error.message || 'task_runner_failed'
          });
        }
      })
      .finally(() => {
        activeTaskIds.delete(item.taskId);
        activeByType[item.outputType] = Math.max(0, activeByType[item.outputType] - 1);
        runTaskQueue();
      });
  }
}

function enqueueTaskRunner(taskId, runner, message = '本地任务已排队') {
  const task = db.prepare('SELECT id, mode_key, output_type, status FROM tasks WHERE id = ?').get(taskId);
  if (!task || task.status === 'cancelled') return;
  removeQueuedTask(taskId);
  const outputType = taskOutputType(task);
  taskQueue.push({ taskId, outputType, runner });
  addTaskDebugLog(taskId, 'queue', 'internal', {
    message,
    outputType,
    pending: taskQueue.length,
    activeImage: activeByType.image,
    activeVideo: activeByType.video,
    imageConcurrency: imageTaskConcurrency,
    videoConcurrency: videoTaskConcurrency
  });
  setTaskStatus(taskId, 'queued', message);
  runTaskQueue();
}

function enqueueGenerationTask(taskId) {
  enqueueTaskRunner(taskId, () => processGenerationTask(taskId), '等待本地生成队列');
}

function cancelTask(taskId, actor = 'user') {
  const task = db.prepare('SELECT * FROM tasks WHERE id = ?').get(taskId);
  if (!task) return { status: 404, payload: { error: 'task_not_found' } };
  if (!isActiveStatus(task.status)) return { status: 409, payload: { error: 'task_not_active', task: mapTask(task) } };
  removeQueuedTask(taskId);
  addTaskDebugLog(taskId, 'cancel', 'internal', {
    actor,
    previousStatus: task.status,
    upstreamRequestId: task.upstream_request_id || '',
    note: task.upstream_request_id ? 'local_polling_cancelled_upstream_may_continue' : 'cancelled_before_upstream_submit'
  });
  setTaskStatus(taskId, 'cancelled', actor === 'admin' ? '管理员取消任务' : '用户取消任务', {
    error_code: 'CANCELLED',
    error_message: task.upstream_request_id ? '本地已取消继续轮询；上游任务可能仍在运行。' : '任务已取消，未提交上游。'
  });
  return { status: 200, payload: { ok: true, task: mapTask(db.prepare('SELECT * FROM tasks WHERE id = ?').get(taskId)) } };
}

function assertTaskNotCancelled(taskId) {
  const task = db.prepare('SELECT status FROM tasks WHERE id = ?').get(taskId);
  if (task?.status === 'cancelled') {
    const error = new Error('task_cancelled');
    error.code = 'TASK_CANCELLED';
    throw error;
  }
}

function parseComfyResponse(data) {
  if (!data || typeof data !== 'object') return {};
  return data.result && typeof data.result === 'object' ? data.result : data;
}

function normalizeOptionPayload(optionResult) {
  let raw = optionResult?.option ?? optionResult;
  if (typeof raw === 'string') {
    try {
      raw = JSON.parse(raw);
    } catch {
      raw = {};
    }
  }
  if (Array.isArray(raw)) {
    const grouped = {};
    raw.forEach((item) => {
      const nodeId = String(item.node_id);
      if (!grouped[nodeId]) grouped[nodeId] = [];
      grouped[nodeId].push(item);
    });
    return grouped;
  }
  return raw && typeof raw === 'object' ? raw : {};
}

function optionItems(option) {
  return Object.values(option && typeof option === 'object' ? option : {})
    .flatMap((value) => (Array.isArray(value) ? value : [value]))
    .filter(Boolean);
}

function parseLocalizedText(value) {
  if (typeof value !== 'string') return String(value || '');
  try {
    const parsed = JSON.parse(value);
    return parsed.zh || parsed.en || parsed.ja || value;
  } catch {
    return value;
  }
}

function isAdultAppName(name) {
  return /nsfw|成人|色情|无审查|足交|口交|自慰|做爱|啪啪|涩图|女上位|后入|fuck|sex|nude/i.test(name);
}

function classifyComfyCandidate({ name, bizId, uploadNodeId }) {
  const isVideo = Number(bizId) === 3 || /视频|video/i.test(name);
  if (isVideo && uploadNodeId) return 'image-video';
  if (isVideo) return 'text-video';
  if (uploadNodeId) return 'image-image';
  return 'text-image';
}

function analyzeComfyOption(option) {
  const items = optionItems(option);
  const typeOf = (item) => String(item.inputs_type || '').toLowerCase();
  const textOf = (item) => `${item.custom_title || ''} ${item.inputs || ''} ${item.class_type || ''}`;
  const stringNodes = items.filter((item) => ['string', 'f_string', 'text'].includes(typeOf(item)));
  const uploadNodes = items.filter((item) => typeOf(item).includes('upload') || ['image', 'video', 'audio'].includes(typeOf(item)));
  const selectNodes = items.filter((item) => typeOf(item) === 'select');
  const seedNodes = items.filter((item) => typeOf(item).includes('seed'));
  const switchNodes = items.filter((item) => typeOf(item) === 'switch');
  const numberNodes = items.filter((item) => typeOf(item) === 'number' || typeOf(item) === 'f_number');
  const promptNode = stringNodes.find((item) => /提示词|prompt|正向|original_prompt|text/i.test(textOf(item))) || stringNodes[0];
  const uploadNode =
    uploadNodes.find((item) => typeOf(item).includes('image')) ||
    uploadNodes.find((item) => typeOf(item).includes('video')) ||
    uploadNodes.find((item) => /上传|图片|视频|image|video/i.test(textOf(item))) ||
    uploadNodes[0];

  return {
    promptNodeId: promptNode ? String(promptNode.node_id) : '',
    uploadNodeId: uploadNode ? String(uploadNode.node_id) : '',
    counts: {
      string: stringNodes.length,
      upload: uploadNodes.length,
      select: selectNodes.length,
      seed: seedNodes.length,
      switch: switchNodes.length,
      number: numberNodes.length
    },
    stringNodes: stringNodes.map(summarizeOptionNode),
    uploadNodes: uploadNodes.map(summarizeOptionNode),
    selectNodes: selectNodes.map(summarizeOptionNode),
    seedNodes: seedNodes.map(summarizeOptionNode),
    switchNodes: switchNodes.map(summarizeOptionNode),
    numberNodes: numberNodes.map(summarizeOptionNode)
  };
}

function summarizeOptionNode(item) {
  const summary = {
    nodeId: String(item.node_id ?? ''),
    inputs: item.inputs || '',
    inputsType: item.inputs_type || '',
    title: item.custom_title || '',
    default: item.inputs_default ?? '',
    ignore: item.inputs_ignore
  };
  if (Array.isArray(item.inputs_option)) {
    summary.options = item.inputs_option.slice(0, 6).map((option) => (typeof option === 'object' ? option.inputname || option.name || option.value || option : option));
  } else if (item.inputs_option && typeof item.inputs_option === 'object') {
    summary.option = item.inputs_option;
  }
  return summary;
}

async function fetchComfyJson(pathname, token, timeoutMs = 20000) {
  const response = await fetch(`https://comfyai.site${pathname}`, {
    headers: buildComfyHeaders(token),
    signal: AbortSignal.timeout(timeoutMs)
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok || data.code === '403' || data.code === '500') {
    const error = new Error('comfy_request_failed');
    error.status = response.status;
    error.detail = data;
    throw error;
  }
  return data;
}

function rowsFromComfyListResponse(data) {
  const result = data.result ?? data;
  if (Array.isArray(result)) return result;
  if (Array.isArray(result?.records)) return result.records;
  if (Array.isArray(result?.list)) return result.list;
  if (Array.isArray(result?.data)) return result.data;
  return [];
}

async function discoverComfyApps({ token, queries, pages = 2, pageSize = 20 }) {
  const found = new Map();
  for (const query of queries) {
    for (let pageNum = 1; pageNum <= pages; pageNum += 1) {
      const data = await fetchComfyJson(
        `/cf/recipes/search-functioname?functionName=${encodeURIComponent(query)}&pageNum=${pageNum}&pageSize=${pageSize}`,
        token
      ).catch(() => null);
      if (!data) continue;
      for (const row of rowsFromComfyListResponse(data)) {
        const generateId = String(row.generateId || row.generateid || '').trim();
        if (!generateId || found.has(generateId)) continue;
        found.set(generateId, { row, sourceQuery: query });
      }
    }
  }

  const candidates = [];
  for (const { row, sourceQuery } of found.values()) {
    const generateId = String(row.generateId || row.generateid || '').trim();
    const name = parseLocalizedText(row.functionName || row.functionname || row.name || row.title || generateId).trim();
    const optionData = await fetchComfyJson(`/cf/recipes/option?generateId=${encodeURIComponent(generateId)}`, token).catch(() => null);
    if (!optionData) continue;
    const option = normalizeOptionPayload(parseComfyResponse(optionData));
    const optionSummary = analyzeComfyOption(option);
    candidates.push({
      generateId,
      appId: String(row.appId || row.appid || ''),
      generateType: String(row.generateType || row.generatetype || '188'),
      bizId: String(row.bizId || row.bizid || ''),
      name,
      coverUrl: row.coverUrl || '',
      credits: String(row.credits ?? ''),
      usedCount: Number(row.usedCount || 0),
      promptNodeId: optionSummary.promptNodeId,
      uploadNodeId: optionSummary.uploadNodeId,
      suggestedMode: classifyComfyCandidate({ name, bizId: row.bizId, uploadNodeId: optionSummary.uploadNodeId }),
      adultFlag: isAdultAppName(name),
      optionSummary,
      sourceQuery
    });
  }
  return candidates.sort((a, b) => Number(a.adultFlag) - Number(b.adultFlag) || b.usedCount - a.usedCount);
}

function saveComfyCandidates(candidates) {
  const statement = db.prepare(`
    INSERT INTO upstream_app_candidates
    (generate_id, app_id, generate_type, biz_id, name, cover_url, credits, used_count, prompt_node_id, upload_node_id, suggested_mode, adult_flag, option_summary_json, source_query, updated_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
    ON CONFLICT(generate_id) DO UPDATE SET
      app_id=excluded.app_id,
      generate_type=excluded.generate_type,
      biz_id=excluded.biz_id,
      name=excluded.name,
      cover_url=excluded.cover_url,
      credits=excluded.credits,
      used_count=excluded.used_count,
      prompt_node_id=excluded.prompt_node_id,
      upload_node_id=excluded.upload_node_id,
      suggested_mode=excluded.suggested_mode,
      adult_flag=excluded.adult_flag,
      option_summary_json=excluded.option_summary_json,
      source_query=excluded.source_query,
      updated_at=CURRENT_TIMESTAMP
  `);
  for (const candidate of candidates) {
    statement.run(
      candidate.generateId,
      candidate.appId,
      candidate.generateType,
      candidate.bizId,
      candidate.name,
      candidate.coverUrl,
      candidate.credits,
      candidate.usedCount,
      candidate.promptNodeId,
      candidate.uploadNodeId,
      candidate.suggestedMode,
      candidate.adultFlag ? 1 : 0,
      JSON.stringify(candidate.optionSummary),
      candidate.sourceQuery
    );
  }
}

async function getComfyToken() {
  if (comfyToken.value && comfyToken.expiresAt > Date.now() + 60000) return comfyToken.value;
  if (!upstreamUserId || !upstreamPassword) {
    const error = new Error('upstream_credentials_missing');
    error.code = 'AUTH_CONFIG_MISSING';
    throw error;
  }

  const response = await fetch('https://comfyai.site/cf/api/login', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      userId: upstreamUserId,
      password: upstreamPassword,
      timestamp: Date.now()
    }),
    signal: AbortSignal.timeout(20000)
  });
  const data = await response.json().catch(() => ({}));
  const token = data.result?.token;
  if (!response.ok || data.code !== '200' || !token) {
    const error = new Error('upstream_login_failed');
    error.code = 'AUTH_FAILED';
    throw error;
  }

  comfyToken.value = token;
  comfyToken.expiresAt = Date.now() + 6 * 60 * 60 * 1000;
  return token;
}

function buildComfyHeaders(token) {
  return { authorization: `Bearer ${token}` };
}

async function fetchComfyOption({ generateId, token, taskId }) {
  addTaskDebugLog(taskId, 'option', 'request', { generateId });
  const response = await fetch(`https://comfyai.site/cf/recipes/option?generateId=${encodeURIComponent(generateId)}`, {
    headers: buildComfyHeaders(token),
    signal: AbortSignal.timeout(20000)
  });
  const data = await response.json().catch(() => ({}));
  addTaskDebugLog(taskId, 'option', 'response', { httpStatus: response.status, body: data });
  if (!response.ok || data.code !== '200') {
    const error = new Error('option_fetch_failed');
    error.code = 'OPTION_FETCH_FAILED';
    throw error;
  }
  return normalizeOptionPayload(parseComfyResponse(data));
}

function cloneOption(option) {
  return JSON.parse(JSON.stringify(option && typeof option === 'object' ? option : {}));
}

function applyPromptToOption(option, promptNodeId, prompt) {
  const nextOption = cloneOption(option);
  const nodeKey = String(promptNodeId);
  const existingItems = Array.isArray(nextOption[nodeKey]) ? nextOption[nodeKey] : [];
  const targetIndex = existingItems.findIndex((item) => String(item.inputs_type).toLowerCase() === 'string');
  if (targetIndex >= 0) {
    existingItems[targetIndex].inputs_value = prompt;
  } else {
    existingItems.push({
      node_id: nodeKey,
      inputs: 'text',
      inputs_type: 'string',
      inputs_value: prompt
    });
  }
  nextOption[nodeKey] = existingItems;
  return nextOption;
}

function applyUploadToOption(option, uploadNodeId, upload = {}) {
  if (!uploadNodeId) return option;
  const nextOption = cloneOption(option);
  const nodeKey = String(uploadNodeId);
  const existingItems = Array.isArray(nextOption[nodeKey]) ? nextOption[nodeKey] : [];
  const targetIndex = existingItems.findIndex((item) => String(item.inputs_type).toLowerCase().includes('upload'));
  if (targetIndex >= 0) {
    existingItems[targetIndex].inputs_value = '';
  } else {
    const isVideo = String(upload.mimeType || '').startsWith('video/');
    existingItems.push({
      node_id: nodeKey,
      inputs: isVideo ? 'video' : 'image',
      inputs_type: isVideo ? 'VideoUpload' : 'ImageUpload',
      inputs_value: ''
    });
  }
  nextOption[nodeKey] = existingItems;
  return nextOption;
}

function normalizeUploadSlots(appConfig) {
  const slots = parseJsonObject(appConfig?.upload_slots_json, {});
  const normalized = {};
  for (const [slotKey, nodeId] of Object.entries(slots)) {
    const cleanKey = String(slotKey || '').trim();
    const cleanNodeId = String(nodeId || '').trim();
    if (cleanKey && cleanNodeId) normalized[cleanKey] = cleanNodeId;
  }
  if (!normalized.main && appConfig?.upload_node_id) normalized.main = String(appConfig.upload_node_id);
  return normalized;
}

function uploadFilesForTask(task) {
  const params = parseJsonObject(task.params_json, {});
  const uploads = params.uploads && typeof params.uploads === 'object' ? params.uploads : {};
  const result = [];
  for (const [slotKey, upload] of Object.entries(uploads)) {
    if (!upload?.path) continue;
    result.push({
      slotKey,
      label: upload.label || slotKey,
      path: upload.path,
      filename: upload.filename || path.basename(upload.path),
      originalName: upload.originalName || upload.filename || path.basename(upload.path),
      mimeType: upload.mimeType || 'application/octet-stream',
      size: upload.size || 0
    });
  }
  if (!result.length && task.input_file_path) {
    result.push({
      slotKey: 'main',
      label: '主图',
      path: task.input_file_path,
      filename: task.input_file_name,
      originalName: task.input_file_name,
      mimeType: task.input_mime_type
    });
  }
  return result;
}

function appConfigForTask(task, params = parseJsonObject(task.params_json, {})) {
  if (params.publicAppGenerateId) {
    const candidate = db.prepare('SELECT * FROM upstream_app_candidates WHERE generate_id = ? AND public_enabled = 1').get(params.publicAppGenerateId);
    if (!candidate) return null;
    return {
      mode_key: task.mode_key,
      provider_key: 'comfyai',
      generate_id: candidate.generate_id,
      app_id: candidate.app_id,
      generate_type: candidate.generate_type || '188',
      prompt_node_id: candidate.prompt_node_id,
      upload_node_id: candidate.upload_node_id,
      upload_slots_json: candidate.upload_node_id ? JSON.stringify({ main: candidate.upload_node_id }) : '{}',
      enabled: 1
    };
  }
  return db.prepare('SELECT * FROM upstream_apps WHERE mode_key = ? AND enabled = 1').get(task.mode_key);
}

function valueIsEmpty(value) {
  return value === null || value === undefined || value === '';
}

function randomIntegerString(minValue, maxValue) {
  const min = Number.isFinite(Number(minValue)) ? Number(minValue) : 0;
  const max = Number.isFinite(Number(maxValue)) ? Math.min(Number(maxValue), Number.MAX_SAFE_INTEGER) : Number.MAX_SAFE_INTEGER;
  const range = Math.max(1, max - min);
  const random = Number.parseInt(randomBytes(6).toString('hex'), 16) / 0xffffffffffff;
  return String(Math.floor(min + random * range));
}

function defaultSelectValue(item) {
  if (!Array.isArray(item.inputs_option)) return item.inputs_default ?? '';
  const matched = item.inputs_option.find((option) => {
    if (!option || typeof option !== 'object') return option === item.inputs_default;
    return option.inputname === item.inputs_default || option.value === item.inputs_default || option.name === item.inputs_default;
  });
  const first = matched || item.inputs_option[0];
  if (!first || typeof first !== 'object') return first ?? '';
  return first.inputname ?? first.value ?? first.name ?? '';
}

function optionChoiceValue(choice) {
  if (!choice || typeof choice !== 'object') return choice;
  return choice.inputname ?? choice.value ?? choice.name ?? choice.label ?? '';
}

function optionChoiceValues(item) {
  if (!Array.isArray(item.inputs_option)) return [];
  return item.inputs_option.map(optionChoiceValue).filter((value) => value !== null && value !== undefined).map(String);
}

function normalizeAspectRatioValue(value) {
  return String(value || '').trim().replace(/：/g, ':');
}

function applyAspectRatioToOption(option, aspectRatio) {
  const requested = normalizeAspectRatioValue(aspectRatio);
  if (!requested) return { option, applied: null };

  const nextOption = cloneOption(option);
  for (const [nodeKey, items] of Object.entries(nextOption)) {
    const list = Array.isArray(items) ? items : [items];
    for (const item of list) {
      if (!item || String(item.inputs_type || '').toLowerCase() !== 'select') continue;
      const choices = optionChoiceValues(item);
      const matchedChoice = choices.find((choice) => normalizeAspectRatioValue(choice) === requested);
      if (!matchedChoice) continue;
      const descriptor = [
        item.inputs,
        item.custom_title,
        item.class_type,
        item.IDS
      ].map((value) => String(value || '').toLowerCase()).join(' ');
      const looksLikeAspectRatio = /aspect|ratio|比例|尺寸|imageaspectratio/.test(descriptor)
        || choices.filter((choice) => /^\d+\s*:\s*\d+$/.test(normalizeAspectRatioValue(choice))).length >= 3;
      if (!looksLikeAspectRatio) continue;
      item.inputs_value = matchedChoice;
      return {
        option: nextOption,
        applied: {
          nodeId: String(item.node_id || nodeKey),
          inputs: item.inputs || '',
          title: item.custom_title || '',
          value: matchedChoice,
          choices
        }
      };
    }
  }

  return { option: nextOption, applied: null };
}

function applyComfyDefaultValues(option) {
  const nextOption = cloneOption(option);
  for (const items of Object.values(nextOption)) {
    const list = Array.isArray(items) ? items : [items];
    for (const item of list) {
      if (!item || !valueIsEmpty(item.inputs_value)) continue;
      const inputType = String(item.inputs_type || '').toLowerCase();
      if (inputType.includes('seed')) {
        const mode = String(item.inputs_valueS || item.inputs_option?.default || '随机');
        item.inputs_value = /固定|fixed/i.test(mode)
          ? String(item.inputs_default ?? item.inputs_option?.default ?? '0')
          : randomIntegerString(item.inputs_option?.min, item.inputs_option?.max);
      } else if (inputType === 'select') {
        item.inputs_value = defaultSelectValue(item);
      } else if (inputType === 'switch') {
        item.inputs_value = item.inputs_default ?? (Array.isArray(item.inputs_option) ? item.inputs_option[0] : '');
      } else if (inputType === 'number' || inputType === 'f_number') {
        item.inputs_value = item.inputs_default ?? item.inputs_option?.default ?? '';
      }
    }
  }
  return nextOption;
}

async function submitComfyTask({ taskId, appConfig, prompt, token, uploadFiles = [], params = {} }) {
  const option = await fetchComfyOption({ generateId: appConfig.generate_id, token, taskId });
  let finalOption = applyPromptToOption(option, appConfig.prompt_node_id, prompt);
  const aspectResult = applyAspectRatioToOption(finalOption, params.aspectRatio);
  finalOption = aspectResult.option;
  if (params.aspectRatio) {
    addTaskDebugLog(taskId, 'option', 'internal', {
      mapping: 'aspect_ratio',
      requested: params.aspectRatio,
      applied: aspectResult.applied
    });
  }
  const uploadSlots = normalizeUploadSlots(appConfig);
  const mappedUploads = uploadFiles
    .map((file) => ({ ...file, nodeId: uploadSlots[file.slotKey] || (file.slotKey === 'main' ? appConfig.upload_node_id : '') }))
    .filter((file) => file.nodeId);
  for (const upload of mappedUploads) {
    finalOption = applyUploadToOption(finalOption, upload.nodeId, upload);
  }
  finalOption = applyComfyDefaultValues(finalOption);
  const data = {
    generateId: appConfig.generate_id,
    appId: appConfig.app_id,
    userId: upstreamUserId,
    option: finalOption
  };
  const form = new FormData();
  form.set('data', new Blob([JSON.stringify(data)], { type: 'application/json' }));
  for (const upload of mappedUploads) {
    const buffer = await readFile(upload.path);
    form.set(String(upload.nodeId), new Blob([buffer], { type: upload.mimeType || 'application/octet-stream' }), upload.filename);
  }
  addTaskDebugLog(taskId, 'submit', 'request', {
    data,
    timeoutMs: comfySubmitTimeoutMs,
    uploads: mappedUploads.map((upload) => ({
      slotKey: upload.slotKey,
      label: upload.label,
      nodeId: upload.nodeId,
      filename: upload.filename,
      mimeType: upload.mimeType,
      size: upload.size || 0
    })),
    skippedUploads: uploadFiles
      .filter((file) => !mappedUploads.some((mapped) => mapped.slotKey === file.slotKey))
      .map((file) => ({ slotKey: file.slotKey, label: file.label, filename: file.filename }))
  });

  const response = await fetch('https://comfyai.site/cf/comfy/submit', {
    method: 'POST',
    headers: buildComfyHeaders(token),
    body: form,
    signal: AbortSignal.timeout(comfySubmitTimeoutMs)
  });
  const result = await response.json().catch(() => ({}));
  addTaskDebugLog(taskId, 'submit', 'response', { httpStatus: response.status, body: result });
  const parsed = parseComfyResponse(result);
  const requestId = parsed.requestId || parsed.requestid || result.requestId || result.requestid;
  if (!response.ok || result.code === '403' || result.code === '500' || !requestId) {
    const error = new Error('submit_failed');
    error.code = 'SUBMIT_FAILED';
    error.detail = JSON.stringify(result).slice(0, 500);
    throw error;
  }
  return requestId;
}

async function pollComfyResult({ taskId, requestId, generateType, token }) {
  addTaskDebugLog(taskId, 'poll', 'request', { requestId, generateType: generateType || '188' });
  const response = await fetch(
    `https://comfyai.site/cf/get/comfyimage?requestId=${encodeURIComponent(requestId)}&generateType=${encodeURIComponent(generateType || '188')}`,
    {
      headers: buildComfyHeaders(token),
      signal: AbortSignal.timeout(20000)
    }
  );
  const data = await response.json().catch(() => ({}));
  addTaskDebugLog(taskId, 'poll', 'response', { httpStatus: response.status, body: data });
  if (!response.ok || data.code === '403') {
    const error = new Error('poll_failed');
    error.code = 'POLL_FAILED';
    throw error;
  }
  return parseComfyResponse(data);
}

function outputUrlsFromImages(images) {
  if (Array.isArray(images)) return images.filter(Boolean);
  return String(images || '')
    .split(/[|｜]/)
    .map((item) => item.trim())
    .filter(Boolean);
}

async function finishTaskFromUpstreamResult(taskId, result) {
  const urls = outputUrlsFromImages(result.images);
  if (!urls.length) {
    const error = new Error('empty_output');
    error.code = 'EMPTY_OUTPUT';
    throw error;
  }
  setTaskStatus(taskId, 'downloading', '下载生成结果');
  db.prepare('DELETE FROM media_files WHERE task_id = ?').run(taskId);
  const localUrls = [];
  for (let index = 0; index < urls.length; index += 1) {
    localUrls.push(await saveRemoteMedia(taskId, urls[index], index));
  }
  setTaskStatus(taskId, 'succeeded', '生成成功', {
    output_url: localUrls[0],
    error_code: '',
    error_message: '',
    credits_deduct: result.creditsDeduct ?? ''
  });
  return localUrls;
}

async function recoverTimedOutTask(task) {
  if (!task?.upstream_request_id) return false;
  const appConfig = db.prepare('SELECT * FROM upstream_apps WHERE mode_key = ?').get(task.mode_key);
  const token = await getComfyToken();
  const result = await pollComfyResult({
    taskId: task.id,
    requestId: task.upstream_request_id,
    generateType: appConfig?.generate_type || '188',
    token
  });
  const status = String(result.status || '').toLowerCase();
  if (status === 'finished' && result.images) {
    const localUrls = await finishTaskFromUpstreamResult(task.id, result);
    addTaskDebugLog(task.id, 'recovery', 'internal', {
      message: 'poll_timeout_recovered',
      localUrls,
      creditsDeduct: result.creditsDeduct ?? ''
    });
    return true;
  }
  if (status === 'fail' || status === 'failed') {
    setTaskStatus(task.id, 'failed', result.message || 'upstream_failed', {
      error_code: 'UPSTREAM_FAILED',
      error_message: result.message || 'upstream_failed'
    });
  }
  return false;
}

let recoveryRunning = false;
async function recoverTimedOutTasks() {
  if (recoveryRunning) return;
  recoveryRunning = true;
  try {
    const tasks = db.prepare(`
      SELECT *
      FROM tasks
      WHERE status = 'failed'
        AND error_code IN ('POLL_TIMEOUT', 'POLL_FAILED')
        AND upstream_request_id != ''
        AND created_at >= datetime('now', '-24 hours')
      ORDER BY updated_at DESC
      LIMIT 8
    `).all();
    for (const task of tasks) {
      await recoverTimedOutTask(task).catch((error) => {
        addTaskDebugLog(task.id, 'recovery', 'internal', {
          code: error.code || 'RECOVERY_FAILED',
          message: error.message || 'recovery_failed'
        });
      });
    }
  } finally {
    recoveryRunning = false;
  }
}

function buildFinalGenerationPrompt(prompt, paramsJson) {
  let params = {};
  try {
    params = JSON.parse(paramsJson || '{}');
  } catch {
    params = {};
  }
  const stylePrompt = String(params.stylePrompt || '').trim();
  const rawPrompt = String(prompt || '').trim();
  if (!stylePrompt) return rawPrompt;
  return rawPrompt.includes(stylePrompt) ? rawPrompt : `${stylePrompt}，${rawPrompt}`;
}

function extensionFromMimeOrName(mimeType, filename) {
  const ext = path.extname(filename || '').toLowerCase();
  if (['.jpg', '.jpeg', '.png', '.webp', '.mp4', '.webm', '.mov'].includes(ext)) return ext;
  if (mimeType === 'image/png') return '.png';
  if (mimeType === 'image/webp') return '.webp';
  if (mimeType === 'video/mp4') return '.mp4';
  if (mimeType === 'video/webm') return '.webm';
  if (mimeType === 'video/quicktime') return '.mov';
  return '.jpg';
}

const uploadSlotLabels = {
  main: '主图',
  reference: '参考图',
  background: '背景图',
  mask: '遮罩图'
};

async function saveUploadFile(taskId, file, slotKey = 'main') {
  if (!file?.buffer?.length) return null;
  const allowedTypes = ['image/jpeg', 'image/png', 'image/webp', 'video/mp4', 'video/webm', 'video/quicktime'];
  if (!allowedTypes.includes(file.mimeType)) {
    const error = new Error('unsupported_upload_type');
    error.status = 400;
    throw error;
  }
  const maxBytes = String(file.mimeType || '').startsWith('video/') ? 120 * 1024 * 1024 : 15 * 1024 * 1024;
  if (file.buffer.length > maxBytes) {
    const error = new Error('upload_too_large');
    error.status = 400;
    throw error;
  }
  await mkdir(path.join(rootDir, 'uploads'), { recursive: true });
  const ext = extensionFromMimeOrName(file.mimeType, file.filename);
  const safeSlot = String(slotKey || 'main').replace(/[^a-z0-9_-]/gi, '').slice(0, 32) || 'main';
  const safeName = `${taskId}-${safeSlot}${ext}`;
  const localPath = path.join(rootDir, 'uploads', safeName);
  await writeFile(localPath, file.buffer);
  return {
    slotKey: safeSlot,
    label: uploadSlotLabels[safeSlot] || safeSlot,
    path: localPath,
    filename: safeName,
    originalName: file.filename || safeName,
    mimeType: file.mimeType,
    size: file.buffer.length
  };
}

async function saveTaskUploadFiles(taskId, files = {}) {
  const uploadMap = {
    main: files.upload_main || files.sourceImage || files.file || null,
    reference: files.upload_reference || null,
    background: files.upload_background || null,
    mask: files.upload_mask || null
  };
  const saved = {};
  for (const [slotKey, file] of Object.entries(uploadMap)) {
    const upload = await saveUploadFile(taskId, file, slotKey);
    if (upload) saved[slotKey] = upload;
  }
  return saved;
}

function extensionFromContentType(contentType) {
  const normalized = String(contentType || '').split(';')[0].trim().toLowerCase();
  const map = {
    'image/jpeg': '.jpg',
    'image/png': '.png',
    'image/webp': '.webp',
    'image/gif': '.gif',
    'video/mp4': '.mp4',
    'video/webm': '.webm',
    'video/quicktime': '.mov'
  };
  return map[normalized] || '';
}

function extensionFromUrl(url, fallback = '.jpg') {
  const pathname = new URL(url, 'https://comfyai.site').pathname;
  const ext = path.extname(pathname).toLowerCase();
  return ['.jpg', '.jpeg', '.png', '.webp', '.gif', '.mp4', '.webm', '.mov'].includes(ext) ? ext : fallback;
}

async function saveRemoteMedia(taskId, mediaUrl, index) {
  await mkdir(path.join(rootDir, 'generated'), { recursive: true });
  const absoluteUrl = new URL(mediaUrl, 'https://comfyai.site').toString();
  const response = await fetch(absoluteUrl, { signal: AbortSignal.timeout(180000) });
  if (!response.ok) {
    const error = new Error('download_failed');
    error.code = 'DOWNLOAD_FAILED';
    throw error;
  }
  const contentType = response.headers.get('content-type') || '';
  const buffer = Buffer.from(await response.arrayBuffer());
  const ext = extensionFromUrl(absoluteUrl, extensionFromContentType(contentType) || '.jpg');
  const filename = `${taskId}-${index + 1}${ext}`;
  const localPath = path.join(rootDir, 'generated', filename);
  await writeFile(localPath, buffer);
  const publicUrl = `/generated/${filename}`;
  const kind = /^video\//i.test(contentType) || ['.mp4', '.webm', '.mov'].includes(ext) ? 'video' : 'output';
  const thumbnail = kind === 'video'
    ? await createVideoThumbnail(localPath, taskId, index)
    : await createImageThumbnail(localPath, taskId, index);
  db.prepare(`
    INSERT INTO media_files (task_id, kind, mime_type, local_path, public_url, thumbnail_path, thumbnail_url, size_bytes)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
  `).run(taskId, kind, contentType, localPath, publicUrl, thumbnail.path, thumbnail.url, buffer.length);
  return publicUrl;
}

function videoFallbackThumbnail(taskId) {
  const task = db.prepare(`
    SELECT m.image_url
    FROM tasks t
    LEFT JOIN mode_configs m ON m.mode_key = t.mode_key
    WHERE t.id = ?
  `).get(taskId);
  return task?.image_url || 'assets/text-to-video.jpg';
}

async function createVideoThumbnail(localPath, taskId, index) {
  try {
    if (!ffmpegPath) throw new Error('ffmpeg_missing');
    await mkdir(path.join(rootDir, 'generated', 'thumbs'), { recursive: true });
    const filename = `${taskId}-${index + 1}-video.jpg`;
    const thumbnailPath = path.join(rootDir, 'generated', 'thumbs', filename);
    await runFfmpeg([
      '-y',
      '-ss',
      '00:00:01',
      '-i',
      localPath,
      '-frames:v',
      '1',
      '-vf',
      'scale=w=900:h=900:force_original_aspect_ratio=decrease',
      '-q:v',
      '3',
      thumbnailPath
    ]);
    const info = await stat(thumbnailPath);
    if (!info.size) throw new Error('empty_video_thumbnail');
    return {
      path: thumbnailPath,
      url: `/generated/thumbs/${filename}`
    };
  } catch (error) {
    return { path: '', url: videoFallbackThumbnail(taskId) };
  }
}

function runFfmpeg(args) {
  return new Promise((resolve, reject) => {
    const child = spawn(ffmpegPath, args, { stdio: ['ignore', 'ignore', 'pipe'] });
    let stderr = '';
    child.stderr.on('data', (chunk) => {
      stderr += chunk.toString();
      if (stderr.length > 4000) stderr = stderr.slice(-4000);
    });
    child.on('error', reject);
    child.on('close', (code) => {
      if (code === 0) resolve();
      else reject(new Error(stderr || `ffmpeg_exit_${code}`));
    });
  });
}

async function createImageThumbnail(localPath, taskId, index) {
  try {
    await mkdir(path.join(rootDir, 'generated', 'thumbs'), { recursive: true });
    const filename = `${taskId}-${index + 1}.webp`;
    const thumbnailPath = path.join(rootDir, 'generated', 'thumbs', filename);
    await sharp(localPath)
      .rotate()
      .resize({ width: 900, height: 900, fit: 'inside', withoutEnlargement: true })
      .webp({ quality: 82 })
      .toFile(thumbnailPath);
    return {
      path: thumbnailPath,
      url: `/generated/thumbs/${filename}`
    };
  } catch (error) {
    return { path: '', url: '' };
  }
}

async function waitForComfyCompletion({ taskId, requestId, generateType, token, maxAttempts = 240 }) {
  let consecutivePollErrors = 0;
  for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
    assertTaskNotCancelled(taskId);
    await new Promise((resolve) => setTimeout(resolve, attempt === 0 ? 1200 : 5000));
    assertTaskNotCancelled(taskId);
    let result;
    try {
      result = await pollComfyResult({ taskId, requestId, generateType, token });
      consecutivePollErrors = 0;
    } catch (error) {
      if (error.code !== 'POLL_FAILED' || consecutivePollErrors >= 6) throw error;
      consecutivePollErrors += 1;
      setTaskStatus(taskId, 'running', `查询上游异常，重试 ${consecutivePollErrors}/6`);
      addTaskDebugLog(taskId, 'poll', 'internal', {
        message: 'transient_poll_error_retry',
        attempt: consecutivePollErrors,
        code: error.code || '',
        detail: error.detail || ''
      });
      continue;
    }
    assertTaskNotCancelled(taskId);
    const status = String(result.status || '').toLowerCase();
    if (status === 'fail' || status === 'failed') {
      const error = new Error(result.message || 'upstream_failed');
      error.code = 'UPSTREAM_FAILED';
      error.detail = result.message || JSON.stringify(result).slice(0, 500);
      throw error;
    }
    if (status === 'finished' && result.images) {
      await finishTaskFromUpstreamResult(taskId, result);
      return true;
    }
    setTaskStatus(taskId, /^(wait|waiting|queue|queued)$/.test(status) ? 'queued' : 'running', status ? `上游状态：${status}` : '轮询上游任务');
  }

  const error = new Error('poll_timeout');
  error.code = 'POLL_TIMEOUT';
  throw error;
}

async function processGenerationTask(taskId) {
  const task = db.prepare('SELECT * FROM tasks WHERE id = ?').get(taskId);
  if (!task) return;
    const taskParams = parseJsonObject(task.params_json, {});
    const appConfig = appConfigForTask(task, taskParams);

  try {
    assertTaskNotCancelled(taskId);
    setTaskStatus(taskId, 'validating', '校验生成配置');
    if (!['text-image', 'image-image', 'text-video', 'image-video'].includes(task.mode_key)) {
      const error = new Error('mode_not_implemented');
      error.code = 'MODE_NOT_IMPLEMENTED';
      throw error;
    }

    const finalPrompt = buildFinalGenerationPrompt(task.prompt_final, task.params_json);
    if (finalPrompt !== task.prompt_final) {
      db.prepare('UPDATE tasks SET prompt_final = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?').run(finalPrompt, taskId);
      addTaskDebugLog(taskId, 'prompt', 'snapshot', {
        promptOriginal: task.prompt_original,
        promptBeforeStyle: task.prompt_final,
        promptFinal: finalPrompt,
        params: taskParams,
        uploads: uploadFilesForTask(task).map((upload) => ({
          slotKey: upload.slotKey,
          label: upload.label,
          filename: upload.filename,
          mimeType: upload.mimeType,
          size: upload.size || 0
        }))
      });
    } else {
      addTaskDebugLog(taskId, 'prompt', 'snapshot', {
        promptOriginal: task.prompt_original,
        promptFinal: finalPrompt,
        params: taskParams,
        uploads: uploadFilesForTask(task).map((upload) => ({
          slotKey: upload.slotKey,
          label: upload.label,
          filename: upload.filename,
          mimeType: upload.mimeType,
          size: upload.size || 0
        }))
      });
    }

    if (!appConfig?.generate_id || !appConfig?.app_id || !appConfig?.prompt_node_id) {
      const error = new Error('generation_config_missing');
      error.code = 'GENERATION_CONFIG_MISSING';
      throw error;
    }
    if (['image-image', 'image-video'].includes(task.mode_key)) {
      const uploadSlots = normalizeUploadSlots(appConfig);
      const uploadFiles = uploadFilesForTask(task);
      if (!uploadSlots.main) {
        const error = new Error('upload_node_missing');
        error.code = 'UPLOAD_NODE_MISSING';
        throw error;
      }
      if (!uploadFiles.some((upload) => upload.slotKey === 'main')) {
        const error = new Error('upload_file_missing');
        error.code = 'UPLOAD_FILE_MISSING';
        throw error;
      }
    }

    const token = await getComfyToken();
    assertTaskNotCancelled(taskId);
    setTaskStatus(taskId, 'submitted', '提交上游任务');
    const requestId = await submitComfyTask({
      taskId,
      appConfig,
      prompt: finalPrompt,
      token,
      uploadFiles: uploadFilesForTask(task),
      params: taskParams
    });
    assertTaskNotCancelled(taskId);
    setTaskStatus(taskId, 'queued', '上游任务已提交', { upstream_request_id: requestId });
    await waitForComfyCompletion({ taskId, requestId, generateType: appConfig.generate_type, token });
  } catch (error) {
    const current = db.prepare('SELECT status FROM tasks WHERE id = ?').get(taskId);
    if (current?.status === 'cancelled' || error.code === 'TASK_CANCELLED') {
      addTaskDebugLog(taskId, 'cancel', 'internal', {
        message: 'task_runner_stopped_after_cancel'
      });
      return;
    }
    addTaskDebugLog(taskId, 'error', 'internal', {
      code: error.code || 'GENERATION_FAILED',
      message: error.message || '生成失败',
      detail: error.detail || ''
    });
    setTaskStatus(taskId, 'failed', error.message || '生成失败', {
      error_code: error.code || 'GENERATION_FAILED',
      error_message: error.detail || error.message || '生成失败'
    });
  }
}

let activeResumeRunning = false;
async function resumeActiveUpstreamTasks() {
  if (activeResumeRunning) return;
  activeResumeRunning = true;
  try {
    const tasks = db.prepare(`
      SELECT *
      FROM tasks
      WHERE status IN ('submitted', 'queued', 'running', 'downloading')
        AND upstream_request_id != ''
        AND created_at >= datetime('now', '-24 hours')
      ORDER BY updated_at ASC
      LIMIT 8
    `).all();
    if (!tasks.length) return;
    const token = await getComfyToken();
    for (const task of tasks) {
      const appConfig = db.prepare('SELECT * FROM upstream_apps WHERE mode_key = ?').get(task.mode_key);
      addTaskDebugLog(task.id, 'resume', 'internal', {
        message: 'resume_active_upstream_task',
        requestId: task.upstream_request_id,
        previousStatus: task.status
      });
      enqueueTaskRunner(task.id, async () => {
        setTaskStatus(task.id, 'running', '服务启动后恢复轮询上游任务');
        try {
          await waitForComfyCompletion({
            taskId: task.id,
            requestId: task.upstream_request_id,
            generateType: appConfig?.generate_type || '188',
            token
          });
        } catch (error) {
          const current = db.prepare('SELECT status FROM tasks WHERE id = ?').get(task.id);
          if (current?.status === 'cancelled' || error.code === 'TASK_CANCELLED') return;
          addTaskDebugLog(task.id, 'error', 'internal', {
            code: error.code || 'RESUME_FAILED',
            message: error.message || 'resume_failed',
            detail: error.detail || ''
          });
          setTaskStatus(task.id, 'failed', error.message || 'resume_failed', {
            error_code: error.code || 'RESUME_FAILED',
            error_message: error.detail || error.message || 'resume_failed'
          });
        }
      }, '等待恢复轮询队列');
    }
  } finally {
    activeResumeRunning = false;
  }
}

function enqueueCreatedTasksAfterRestart() {
  const tasks = db.prepare(`
    SELECT id
    FROM tasks
    WHERE status IN ('created', 'validating')
      AND upstream_request_id = ''
      AND created_at >= datetime('now', '-24 hours')
    ORDER BY created_at ASC
    LIMIT 20
  `).all();
  tasks.forEach((task) => enqueueGenerationTask(task.id));
}

async function refinePromptWithProvider(body) {
  const prompt = String(body.prompt || '').trim();
  if (!prompt) {
    const error = new Error('empty_prompt');
    error.status = 400;
    throw error;
  }
  if (prompt.length > 2000) {
    const error = new Error('prompt_too_long');
    error.status = 400;
    throw error;
  }

  const config = db.prepare('SELECT * FROM prompt_refine_configs WHERE id = 1').get();
  if (!config || !config.enabled) {
    const error = new Error('prompt_refine_disabled');
    error.status = 503;
    throw error;
  }

  const provider = db.prepare('SELECT * FROM providers WHERE provider_key = ? AND type = ? AND enabled = 1').get(config.provider_key, 'prompt_refine');
  if (!provider) {
    const error = new Error('prompt_provider_disabled');
    error.status = 503;
    throw error;
  }

  const baseUrl = normalizeBaseUrl(promptProviderBaseUrl || provider.base_url);
  const model = promptProviderModel || provider.model;
  if (!baseUrl || !model || !promptProviderApiKey) {
    const error = new Error('prompt_provider_not_configured');
    error.status = 503;
    throw error;
  }

  const startedAt = Date.now();
  const messages = [
    { role: 'system', content: config.system_prompt },
    { role: 'user', content: buildPromptRefineUserMessage({ ...body, prompt }) }
  ];

  try {
    const response = await fetch(`${baseUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${promptProviderApiKey}`,
        'content-type': 'application/json'
      },
      body: JSON.stringify({
        model,
        messages,
        temperature: Number(config.temperature),
        max_tokens: Number(config.max_tokens)
      }),
      signal: AbortSignal.timeout(Number(provider.timeout_ms || 30000))
    });

    const durationMs = Date.now() - startedAt;
    const data = await response.json().catch(() => ({}));
    if (!response.ok) {
      logProviderCall({
        providerKey: provider.provider_key,
        operation: 'prompt_refine',
        status: 'failed',
        statusCode: response.status,
        durationMs,
        errorCode: data.error?.code || data.error?.type || 'UPSTREAM_ERROR',
        promptChars: prompt.length
      });
      const error = new Error('prompt_refine_failed');
      error.status = 502;
      error.logged = true;
      throw error;
    }

    const refinedPrompt = cleanRefinedPrompt(data.choices?.[0]?.message?.content);
    if (!refinedPrompt) {
      logProviderCall({
        providerKey: provider.provider_key,
        operation: 'prompt_refine',
        status: 'failed',
        statusCode: response.status,
        durationMs,
        errorCode: 'EMPTY_RESPONSE',
        promptChars: prompt.length
      });
      const error = new Error('prompt_refine_empty_response');
      error.status = 502;
      error.logged = true;
      throw error;
    }

    logProviderCall({
      providerKey: provider.provider_key,
      operation: 'prompt_refine',
      status: 'succeeded',
      statusCode: response.status,
      durationMs,
      promptChars: prompt.length
    });

    return {
      refinedPrompt,
      provider: provider.provider_key,
      model,
      durationMs
    };
  } catch (error) {
    const errorStatus = error.status || 502;
    const errorMessage = error.status ? error.message : 'prompt_refine_failed';
    if (!error.status) {
      logProviderCall({
        providerKey: provider.provider_key,
        operation: 'prompt_refine',
        status: 'failed',
        durationMs: Date.now() - startedAt,
        errorCode: error.name === 'TimeoutError' ? 'TIMEOUT' : 'NETWORK_ERROR',
        promptChars: prompt.length
      });
    }
    if (config.fallback_enabled && errorStatus === 502) {
      logProviderCall({
        providerKey: provider.provider_key,
        operation: 'prompt_refine',
        status: 'fallback',
        durationMs: Date.now() - startedAt,
        errorCode: errorMessage,
        promptChars: prompt.length
      });
      return {
        refinedPrompt: buildLocalRefinedPrompt({ ...body, prompt }),
        provider: 'local-fallback',
        model: 'local-template',
        durationMs: Date.now() - startedAt,
        fallback: true
      };
    }
    const wrappedError = new Error(errorMessage);
    wrappedError.status = errorStatus;
    throw wrappedError;
  }
}

async function serveStatic(req, res, url) {
  let pathname = decodeURIComponent(url.pathname);
  if (pathname === '/') pathname = '/index.html';
  if (pathname === '/product.html') {
    sendJson(res, 404, { error: 'not_found' });
    return;
  }
  const filePath = path.resolve(rootDir, `.${pathname}`);

  if (!filePath.startsWith(rootDir)) {
    sendJson(res, 404, { error: 'not_found' });
    return;
  }

  try {
    const fileStat = await stat(filePath);
    if (!fileStat.isFile()) {
      sendJson(res, 404, { error: 'not_found' });
      return;
    }
    const ext = path.extname(filePath);
    const isDownload = url.searchParams.get('download') === '1';
    const isCacheableMedia = pathname.startsWith('/generated/') || pathname.startsWith('/uploads/') || pathname.startsWith('/assets/');
    const headers = {
      'content-type': mimeTypes[ext] || 'application/octet-stream',
      'accept-ranges': 'bytes',
      'cache-control': isCacheableMedia ? 'public, max-age=31536000, immutable' : 'no-cache'
    };
    if (isDownload) {
      const filename = path.basename(filePath).replace(/[^\w.\-()[\]\u4e00-\u9fa5]/g, '_') || 'ai-creative-studio-output';
      headers['content-disposition'] = `attachment; filename="${filename}"`;
      headers['cache-control'] = 'no-store';
    }
    const range = req.headers.range;
    if (range && !isDownload) {
      const match = String(range).match(/^bytes=(\d*)-(\d*)$/);
      if (match) {
        const start = match[1] === '' ? Math.max(0, fileStat.size - Number(match[2] || 0)) : Number(match[1]);
        const end = match[2] === '' ? fileStat.size - 1 : Math.min(fileStat.size - 1, Number(match[2]));
        if (Number.isFinite(start) && Number.isFinite(end) && start <= end && start < fileStat.size) {
          headers['content-length'] = end - start + 1;
          headers['content-range'] = `bytes ${start}-${end}/${fileStat.size}`;
          res.writeHead(206, headers);
          createReadStream(filePath, { start, end }).pipe(res);
          return;
        }
      }
      res.writeHead(416, { 'content-range': `bytes */${fileStat.size}` });
      res.end();
      return;
    }
    headers['content-length'] = fileStat.size;
    res.writeHead(200, headers);
    createReadStream(filePath).pipe(res);
  } catch {
    const fallback = path.join(rootDir, 'index.html');
    const body = await readFile(fallback);
    res.writeHead(200, {
      'content-type': 'text/html; charset=utf-8',
      'content-length': body.length
    });
    res.end(body);
  }
}

async function handleApi(req, res, url) {
  if (req.method === 'GET' && url.pathname === '/api/health') {
    sendJson(res, 200, { ok: true, mode: 'v8-operations-visibility' });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/api/access/status') {
    const token = req.headers['x-studio-token'] || '';
    sendJson(res, 200, {
      ok: true,
      required: publicAccessEnabled(),
      authenticated: !publicAccessEnabled() || Boolean(token && publicSessions.has(String(token)))
    });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/access/login') {
    const body = await readBody(req);
    if (!publicAccessEnabled() || safeEqual(body.accessKey || '', publicAccessKey)) {
      const token = randomBytes(24).toString('hex');
      publicSessions.set(token, { createdAt: Date.now() });
      sendJson(res, 200, { ok: true, token, required: publicAccessEnabled() });
      return;
    }
    sendJson(res, 401, { error: 'invalid_access_key' });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/api/public/config') {
    if (!requirePublicAccess(req, res)) return;
    sendJson(res, 200, readPublicConfig());
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/prompts/refine') {
    if (!requirePublicAccess(req, res)) return;
    try {
      const body = await readBody(req);
      const result = await refinePromptWithProvider(body);
      sendJson(res, 200, { ok: true, ...result });
    } catch (error) {
      sendJson(res, error.status || 500, { error: error.message || 'prompt_refine_failed' });
    }
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/tasks') {
    if (!requirePublicAccess(req, res)) return;
    const isMultipart = String(req.headers['content-type'] || '').includes('multipart/form-data');
    const parsed = isMultipart ? await readMultipartBody(req) : null;
    const body = parsed ? parsed.fields : await readBody(req);
    const modeKey = body.modeKey || 'text-image';
    const prompt = String(body.prompt || '').trim();
    if (!prompt) {
      sendJson(res, 400, { error: 'empty_prompt' });
      return;
    }

    const taskId = createTaskId();
    let uploadFiles = {};
    try {
      uploadFiles = await saveTaskUploadFiles(taskId, parsed?.files || {});
    } catch (error) {
      sendJson(res, error.status || 400, { error: error.message || 'upload_failed' });
      return;
    }
    const params = typeof body.params === 'string' ? JSON.parse(body.params || '{}') : body.params || {};
    if (Object.keys(uploadFiles).length) {
      params.uploads = uploadFiles;
    }
    const mainUpload = uploadFiles.main || null;
    db.prepare(`
      INSERT INTO tasks
      (id, mode_key, status, prompt_original, prompt_final, negative_prompt, params_json, input_file_path, input_file_name, input_mime_type, output_type)
      VALUES (?, ?, 'created', ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      taskId,
      modeKey,
      body.promptOriginal || prompt,
      prompt,
      body.negativePrompt || '',
      JSON.stringify(params),
      mainUpload?.path || '',
      mainUpload?.filename || '',
      mainUpload?.mimeType || '',
      modeKey.includes('video') ? 'video' : 'image'
    );
    db.prepare('INSERT INTO task_events (task_id, to_status, message) VALUES (?, ?, ?)').run(taskId, 'created', '本地任务已创建');
    enqueueGenerationTask(taskId);
    sendJson(res, 202, { ok: true, task: mapTask(db.prepare('SELECT * FROM tasks WHERE id = ?').get(taskId)) });
    return;
  }

  const taskMatch = url.pathname.match(/^\/api\/tasks\/([^/]+)$/);
  if (req.method === 'GET' && taskMatch) {
    if (!requirePublicAccess(req, res)) return;
    const task = db.prepare('SELECT * FROM tasks WHERE id = ?').get(taskMatch[1]);
    if (!task) {
      sendJson(res, 404, { error: 'task_not_found' });
      return;
    }
    const events = db.prepare('SELECT * FROM task_events WHERE task_id = ? ORDER BY id').all(task.id);
    const media = taskMedia(task.id);
    sendJson(res, 200, { ok: true, task: mapTask(task), events, media });
    return;
  }

  if (req.method === 'DELETE' && taskMatch) {
    if (!requirePublicAccess(req, res)) return;
    const result = await deleteTask(taskMatch[1], 'user');
    sendJson(res, result.status, result.payload);
    return;
  }

  const retryMatch = url.pathname.match(/^\/api\/tasks\/([^/]+)\/retry$/);
  if (req.method === 'POST' && retryMatch) {
    if (!requirePublicAccess(req, res)) return;
    const source = db.prepare('SELECT * FROM tasks WHERE id = ?').get(retryMatch[1]);
    if (!source) {
      sendJson(res, 404, { error: 'task_not_found' });
      return;
    }
    if (!['succeeded', 'failed'].includes(source.status)) {
      sendJson(res, 409, { error: 'task_still_active' });
      return;
    }
    const taskId = createTaskId();
    db.prepare(`
      INSERT INTO tasks
      (id, mode_key, status, prompt_original, prompt_final, negative_prompt, params_json, input_file_path, input_file_name, input_mime_type, output_type)
      VALUES (?, ?, 'created', ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      taskId,
      source.mode_key,
      source.prompt_original,
      source.prompt_final || source.prompt_original,
      source.negative_prompt,
      source.params_json,
      source.input_file_path,
      source.input_file_name,
      source.input_mime_type,
      source.output_type
    );
    db.prepare('INSERT INTO task_events (task_id, to_status, message) VALUES (?, ?, ?)').run(taskId, 'created', `从 ${source.id} 重试`);
    enqueueGenerationTask(taskId);
    sendJson(res, 202, { ok: true, task: mapTask(db.prepare('SELECT * FROM tasks WHERE id = ?').get(taskId)) });
    return;
  }

  const cancelMatch = url.pathname.match(/^\/api\/tasks\/([^/]+)\/cancel$/);
  if (req.method === 'POST' && cancelMatch) {
    if (!requirePublicAccess(req, res)) return;
    const result = cancelTask(cancelMatch[1], 'user');
    sendJson(res, result.status, result.payload);
    return;
  }

  if (req.method === 'GET' && url.pathname === '/api/history') {
    if (!requirePublicAccess(req, res)) return;
    const tasks = queryTasksFromParams(url.searchParams, 32).map(mapTaskWithMedia);
    sendJson(res, 200, { ok: true, tasks });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/login') {
    const body = await readBody(req);
    if (safeEqual(body.username || '', adminUsername) && safeEqual(body.password || '', adminPassword)) {
      const token = randomBytes(24).toString('hex');
      sessions.set(token, { username: adminUsername, createdAt: Date.now() });
      sendJson(res, 200, { token });
      return;
    }
    sendJson(res, 401, { error: 'invalid_login' });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/api/admin/config') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    sendJson(res, 200, readAdminConfig());
    return;
  }

  if (req.method === 'GET' && url.pathname === '/api/admin/developer-doc') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    sendJson(res, 200, {
      ok: true,
      updatedAt: '2026-06-16',
      markdown: developerHandoffMarkdown()
    });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/api/admin/tasks') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    sendJson(res, 200, { ok: true, tasks: queryTasksFromParams(url.searchParams, 80).map(mapTask) });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/api/admin/storage') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    sendJson(res, 200, { ok: true, storage: await readStorageStats() });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/storage/cleanup') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const body = await readBody(req);
    const result = await cleanupStorage({
      olderThanDays: Number(body.olderThanDays || 30),
      includeUploads: body.includeUploads !== false,
      includeGenerated: body.includeGenerated !== false
    });
    audit(admin.username, 'cleanup', 'storage', `${body.olderThanDays || 30}d`, result);
    sendJson(res, 200, { ok: true, result, storage: await readStorageStats(), config: readAdminConfig() });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/api/admin/config-export') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    audit(admin.username, 'export', 'config', 'snapshot', {});
    sendJson(res, 200, { ok: true, snapshot: exportConfigSnapshot() });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/tasks/recover-timeouts') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    await recoverTimedOutTasks();
    audit(admin.username, 'recover', 'tasks', 'poll_timeout', {});
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  const adminTaskCancelMatch = url.pathname.match(/^\/api\/admin\/tasks\/([^/]+)\/cancel$/);
  if (req.method === 'POST' && adminTaskCancelMatch) {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const result = cancelTask(adminTaskCancelMatch[1], 'admin');
    if (result.status === 200) audit(admin.username, 'cancel', 'task', adminTaskCancelMatch[1], {});
    sendJson(res, result.status, result.status === 200 ? { ...result.payload, config: readAdminConfig() } : result.payload);
    return;
  }

  const adminTaskDebugMatch = url.pathname.match(/^\/api\/admin\/tasks\/([^/]+)\/debug$/);
  if (req.method === 'GET' && adminTaskDebugMatch) {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const task = db.prepare('SELECT * FROM tasks WHERE id = ?').get(adminTaskDebugMatch[1]);
    if (!task) {
      sendJson(res, 404, { error: 'task_not_found' });
      return;
    }
    const events = db.prepare('SELECT * FROM task_events WHERE task_id = ? ORDER BY id').all(task.id);
    const debugLogs = db.prepare('SELECT * FROM task_debug_logs WHERE task_id = ? ORDER BY id').all(task.id).map((row) => ({
      id: row.id,
      stage: row.stage,
      direction: row.direction,
      payload: JSON.parse(row.payload_json || '{}'),
      createdAt: row.created_at
    }));
    sendJson(res, 200, { ok: true, task: mapTask(task), events, debugLogs });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/comfy/discover') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const body = await readBody(req);
    try {
      const token = await getComfyToken();
      const queries = String(body.queries || '')
        .split(/[\n,，]/)
        .map((item) => item.trim())
        .filter(Boolean);
      const candidates = await discoverComfyApps({
        token,
        queries: queries.length ? queries : ['', '通用文生图', '文生图', '图生图', '角色一致性', '换背景', '文生视频', '图生视频', '视频'],
        pages: Math.min(Math.max(Number(body.pages || 2), 1), 5),
        pageSize: Math.min(Math.max(Number(body.pageSize || 20), 5), 50)
      });
      saveComfyCandidates(candidates);
      audit(admin.username, 'discover', 'comfy_apps', 'search', {
        count: candidates.length,
        queries: queries.length ? queries : 'default',
        pages: body.pages || 2
      });
      sendJson(res, 200, { ok: true, count: candidates.length, config: readAdminConfig() });
    } catch (error) {
      sendJson(res, error.status || 500, { error: error.message || 'comfy_discover_failed' });
    }
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/comfy/apply-candidate') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const body = await readBody(req);
    const candidate = db.prepare('SELECT * FROM upstream_app_candidates WHERE generate_id = ?').get(body.generateId || '');
    if (!candidate) {
      sendJson(res, 404, { error: 'candidate_not_found' });
      return;
    }
    const modeKey = body.modeKey || candidate.suggested_mode || 'text-image';
    const modeConfig = db.prepare('SELECT * FROM mode_configs WHERE mode_key = ?').get(modeKey);
    if (!modeConfig) {
      sendJson(res, 400, { error: 'mode_not_found' });
      return;
    }
    if (!modeConfig.requires_upload && candidate.upload_node_id) {
      sendJson(res, 400, { error: 'candidate_requires_upload' });
      return;
    }
    if (modeConfig.requires_upload && !candidate.upload_node_id) {
      sendJson(res, 400, { error: 'candidate_missing_upload_node' });
      return;
    }
    db.prepare(`
      INSERT INTO upstream_apps (mode_key, provider_key, generate_id, app_id, generate_type, prompt_node_id, upload_node_id, enabled, updated_at)
      VALUES (?, 'comfyai', ?, ?, ?, ?, ?, 1, CURRENT_TIMESTAMP)
      ON CONFLICT(mode_key) DO UPDATE SET
        provider_key='comfyai',
        generate_id=excluded.generate_id,
        app_id=excluded.app_id,
        generate_type=excluded.generate_type,
        prompt_node_id=excluded.prompt_node_id,
        upload_node_id=excluded.upload_node_id,
        enabled=1,
        updated_at=CURRENT_TIMESTAMP
    `).run(modeKey, candidate.generate_id, candidate.app_id, candidate.generate_type || '188', candidate.prompt_node_id, candidate.upload_node_id);
    audit(admin.username, 'apply', 'upstream_app_candidate', candidate.generate_id, {
      modeKey,
      name: candidate.name,
      promptNodeId: candidate.prompt_node_id,
      uploadNodeId: candidate.upload_node_id
    });
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/comfy/public-app') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const body = await readBody(req);
    const generateId = String(body.generateId || '').trim();
    const candidate = db.prepare('SELECT * FROM upstream_app_candidates WHERE generate_id = ?').get(generateId);
    if (!candidate) {
      sendJson(res, 404, { error: 'candidate_not_found' });
      return;
    }
    db.prepare(`
      UPDATE upstream_app_candidates
      SET public_enabled = ?,
          public_description = ?,
          public_doc = ?,
          public_sort_order = ?,
          nav_enabled = ?,
          nav_sort_order = ?,
          nav_label = ?,
          prompt_refine_enabled = ?,
          updated_at = CURRENT_TIMESTAMP
      WHERE generate_id = ?
    `).run(
      parseBoolean(body.publicEnabled) ? 1 : 0,
      String(body.publicDescription || '').trim(),
      String(body.publicDoc || '').trim(),
      Number(body.publicSortOrder || 0),
      parseBoolean(body.navEnabled) ? 1 : 0,
      Number(body.navSortOrder || 100),
      String(body.navLabel || '').trim(),
      parseBoolean(body.promptRefineEnabled) ? 1 : 0,
      generateId
    );
    audit(admin.username, 'upsert', 'public_app', generateId, {
      name: candidate.name,
      publicEnabled: parseBoolean(body.publicEnabled),
      navEnabled: parseBoolean(body.navEnabled),
      promptRefineEnabled: parseBoolean(body.promptRefineEnabled),
      publicDescription: body.publicDescription,
      publicSortOrder: body.publicSortOrder,
      navSortOrder: body.navSortOrder
    });
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/modes') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const body = await readBody(req);
    db.prepare(`
      INSERT INTO mode_configs
      (mode_key, label, subtitle, button_label, output_type, requires_upload, default_prompt, result_title, result_meta, image_url, enabled, sort_order, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
      ON CONFLICT(mode_key) DO UPDATE SET
        label=excluded.label,
        subtitle=excluded.subtitle,
        button_label=excluded.button_label,
        output_type=excluded.output_type,
        requires_upload=excluded.requires_upload,
        default_prompt=excluded.default_prompt,
        result_title=excluded.result_title,
        result_meta=excluded.result_meta,
        image_url=excluded.image_url,
        enabled=excluded.enabled,
        sort_order=excluded.sort_order,
        updated_at=CURRENT_TIMESTAMP
    `).run(body.modeKey, body.label, body.subtitle, body.button, body.outputType, body.upload ? 1 : 0, body.prompt, body.title || titleFromPrompt(body.prompt || body.label), body.meta, body.image, body.enabled ? 1 : 0, Number(body.sortOrder || 0));
    audit(admin.username, 'upsert', 'mode_config', body.modeKey, body);
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/styles') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const body = await readBody(req);
    const styleKey = String(body.styleKey || '').trim();
    const label = String(body.label || '').trim();
    if (!styleKey || !label) {
      sendJson(res, 400, { error: 'style_key_and_label_required' });
      return;
    }
    db.prepare(`
      INSERT INTO style_configs (style_key, label, prompt_prefix, enabled, sort_order, updated_at)
      VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
      ON CONFLICT(style_key) DO UPDATE SET
        label=excluded.label,
        prompt_prefix=excluded.prompt_prefix,
        enabled=excluded.enabled,
        sort_order=excluded.sort_order,
        updated_at=CURRENT_TIMESTAMP
    `).run(styleKey, label, String(body.promptPrefix || '').trim(), parseBoolean(body.enabled) ? 1 : 0, Number(body.sortOrder || 0));
    audit(admin.username, 'upsert', 'style_config', styleKey, {
      ...body,
      styleKey,
      label,
      enabled: parseBoolean(body.enabled)
    });
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  const styleDeleteMatch = url.pathname.match(/^\/api\/admin\/styles\/(.+)$/);
  if (req.method === 'DELETE' && styleDeleteMatch) {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const styleKey = decodeURIComponent(styleDeleteMatch[1] || '').trim();
    if (!styleKey) {
      sendJson(res, 400, { error: 'default_style_cannot_delete' });
      return;
    }
    const style = db.prepare('SELECT * FROM style_configs WHERE style_key = ?').get(styleKey);
    if (!style) {
      sendJson(res, 404, { error: 'style_not_found' });
      return;
    }
    db.prepare('DELETE FROM style_configs WHERE style_key = ?').run(styleKey);
    audit(admin.username, 'delete', 'style_config', styleKey, { label: style.label });
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/templates') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const body = await readBody(req);
    const scopeType = String(body.scopeType || 'mode').trim() === 'app' ? 'app' : 'mode';
    const scopeId = String(body.scopeId || body.modeKey || '').trim();
    const modeKey = scopeType === 'app'
      ? String(body.modeKey || 'text-image').trim()
      : scopeId;
    const title = String(body.title || '').trim();
    const prompt = String(body.prompt || '').trim();
    if (!scopeId || !modeKey || !title || !prompt) {
      sendJson(res, 400, { error: 'template_scope_title_prompt_required' });
      return;
    }
    if (scopeType === 'app') {
      const app = db.prepare('SELECT suggested_mode FROM upstream_app_candidates WHERE generate_id = ?').get(scopeId);
      if (!app) {
        sendJson(res, 400, { error: 'template_app_not_found' });
        return;
      }
    }
    if (body.id) {
      db.prepare('UPDATE prompt_templates SET mode_key=?, scope_type=?, scope_id=?, title=?, prompt=?, enabled=?, sort_order=?, updated_at=CURRENT_TIMESTAMP WHERE id=?').run(
        modeKey,
        scopeType,
        scopeId,
        title,
        prompt,
        parseBoolean(body.enabled) ? 1 : 0,
        Number(body.sortOrder || 0),
        Number(body.id)
      );
    } else {
      db.prepare('INSERT INTO prompt_templates (mode_key, scope_type, scope_id, title, prompt, enabled, sort_order) VALUES (?, ?, ?, ?, ?, ?, ?)').run(
        modeKey,
        scopeType,
        scopeId,
        title,
        prompt,
        parseBoolean(body.enabled) ? 1 : 0,
        Number(body.sortOrder || 0)
      );
    }
    audit(admin.username, 'upsert', 'prompt_template', body.id || 'new', {
      ...body,
      modeKey,
      scopeType,
      scopeId,
      title,
      enabled: parseBoolean(body.enabled)
    });
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  const templateDeleteMatch = url.pathname.match(/^\/api\/admin\/templates\/(\d+)$/);
  if (req.method === 'DELETE' && templateDeleteMatch) {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const id = Number(templateDeleteMatch[1]);
    const template = db.prepare('SELECT * FROM prompt_templates WHERE id = ?').get(id);
    if (!template) {
      sendJson(res, 404, { error: 'template_not_found' });
      return;
    }
    db.prepare('DELETE FROM prompt_templates WHERE id = ?').run(id);
    audit(admin.username, 'delete', 'prompt_template', String(id), {
      modeKey: template.mode_key,
      title: template.title
    });
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/waiting-tips') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const body = await readBody(req);
    const allowedStatuses = new Set(['all', 'preparing', 'queued', 'running', 'downloading']);
    const allowedOutputs = new Set(['all', 'image', 'video']);
    const statusScope = allowedStatuses.has(String(body.statusScope || 'all')) ? String(body.statusScope || 'all') : 'all';
    const outputScope = allowedOutputs.has(String(body.outputScope || 'all')) ? String(body.outputScope || 'all') : 'all';
    const title = String(body.title || '').trim();
    const tipBody = String(body.body || '').trim();
    if (!title || !tipBody) {
      sendJson(res, 400, { error: 'waiting_tip_title_body_required' });
      return;
    }
    if (body.id) {
      db.prepare('UPDATE waiting_tips SET status_scope=?, output_scope=?, title=?, body=?, enabled=?, sort_order=?, updated_at=CURRENT_TIMESTAMP WHERE id=?').run(
        statusScope,
        outputScope,
        title,
        tipBody,
        parseBoolean(body.enabled) ? 1 : 0,
        Number(body.sortOrder || 0),
        Number(body.id)
      );
    } else {
      db.prepare('INSERT INTO waiting_tips (status_scope, output_scope, title, body, enabled, sort_order) VALUES (?, ?, ?, ?, ?, ?)').run(
        statusScope,
        outputScope,
        title,
        tipBody,
        parseBoolean(body.enabled) ? 1 : 0,
        Number(body.sortOrder || 0)
      );
    }
    audit(admin.username, 'upsert', 'waiting_tip', body.id || 'new', {
      ...body,
      statusScope,
      outputScope,
      title,
      enabled: parseBoolean(body.enabled)
    });
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  const waitingTipDeleteMatch = url.pathname.match(/^\/api\/admin\/waiting-tips\/(\d+)$/);
  if (req.method === 'DELETE' && waitingTipDeleteMatch) {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const id = Number(waitingTipDeleteMatch[1]);
    const tip = db.prepare('SELECT * FROM waiting_tips WHERE id = ?').get(id);
    if (!tip) {
      sendJson(res, 404, { error: 'waiting_tip_not_found' });
      return;
    }
    db.prepare('DELETE FROM waiting_tips WHERE id = ?').run(id);
    audit(admin.username, 'delete', 'waiting_tip', String(id), {
      title: tip.title,
      statusScope: tip.status_scope,
      outputScope: tip.output_scope
    });
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/providers') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const body = await readBody(req);
    db.prepare(`
      INSERT INTO providers (provider_key, type, name, base_url, model, enabled, timeout_ms, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
      ON CONFLICT(provider_key) DO UPDATE SET
        type=excluded.type,
        name=excluded.name,
        base_url=excluded.base_url,
        model=excluded.model,
        enabled=excluded.enabled,
        timeout_ms=excluded.timeout_ms,
        updated_at=CURRENT_TIMESTAMP
    `).run(body.providerKey, body.type, body.name, body.baseUrl || '', body.model || '', body.enabled ? 1 : 0, Number(body.timeoutMs || 30000));
    audit(admin.username, 'upsert', 'provider', body.providerKey, { ...body, secret: undefined });
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/prompt-refine-config') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const body = await readBody(req);
    db.prepare(`
      INSERT INTO prompt_refine_configs (id, provider_key, system_prompt, temperature, max_tokens, fallback_enabled, enabled, updated_at)
      VALUES (1, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
      ON CONFLICT(id) DO UPDATE SET
        provider_key=excluded.provider_key,
        system_prompt=excluded.system_prompt,
        temperature=excluded.temperature,
        max_tokens=excluded.max_tokens,
        fallback_enabled=excluded.fallback_enabled,
        enabled=excluded.enabled,
        updated_at=CURRENT_TIMESTAMP
    `).run(
      body.providerKey || 'prompt-openai-compatible',
      body.systemPrompt || '',
      Number(body.temperature || 0.4),
      Number(body.maxTokens || 900),
      body.fallbackEnabled ? 1 : 0,
      body.enabled ? 1 : 0
    );
    audit(admin.username, 'upsert', 'prompt_refine_config', '1', {
      providerKey: body.providerKey,
      temperature: body.temperature,
      maxTokens: body.maxTokens,
      fallbackEnabled: body.fallbackEnabled,
      enabled: body.enabled
    });
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/admin/upstream-apps') {
    const admin = requireAdmin(req, res);
    if (!admin) return;
    const body = await readBody(req);
    const uploadSlotsJson = JSON.stringify(parseJsonObject(body.uploadSlotsJson, {}));
    db.prepare(`
      INSERT INTO upstream_apps (mode_key, provider_key, generate_id, app_id, generate_type, prompt_node_id, upload_node_id, upload_slots_json, enabled, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
      ON CONFLICT(mode_key) DO UPDATE SET
        provider_key=excluded.provider_key,
        generate_id=excluded.generate_id,
        app_id=excluded.app_id,
        generate_type=excluded.generate_type,
        prompt_node_id=excluded.prompt_node_id,
        upload_node_id=excluded.upload_node_id,
        upload_slots_json=excluded.upload_slots_json,
        enabled=excluded.enabled,
        updated_at=CURRENT_TIMESTAMP
    `).run(
      body.modeKey || 'text-image',
      body.providerKey || 'comfyai',
      body.generateId || '',
      body.appId || '',
      body.generateType || '188',
      body.promptNodeId || '',
      body.uploadNodeId || '',
      uploadSlotsJson,
      body.enabled ? 1 : 0
    );
    audit(admin.username, 'upsert', 'upstream_app', body.modeKey || 'text-image', {
      modeKey: body.modeKey,
      providerKey: body.providerKey,
      generateId: body.generateId,
      appId: body.appId,
      generateType: body.generateType,
      promptNodeId: body.promptNodeId,
      uploadNodeId: body.uploadNodeId,
      uploadSlotsJson,
      enabled: body.enabled
    });
    sendJson(res, 200, { ok: true, config: readAdminConfig() });
    return;
  }

  sendJson(res, 404, { error: 'not_found' });
}

const server = createServer(async (req, res) => {
  try {
    const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
    if (url.pathname.startsWith('/api/')) {
      await handleApi(req, res, url);
      return;
    }
    await serveStatic(req, res, url);
  } catch (error) {
    console.error(error);
    sendJson(res, 500, { error: 'internal_error' });
  }
});

server.listen(port, host, () => {
  console.log(`AI Creative Studio V8 operations visibility service listening on http://${host}:${port}`);
  setTimeout(() => enqueueCreatedTasksAfterRestart(), 500);
  setTimeout(() => resumeActiveUpstreamTasks().catch((error) => console.error('active task resume failed', error)), 1000);
  setTimeout(() => recoverTimedOutTasks().catch((error) => console.error('timeout recovery failed', error)), 3000);
  setInterval(() => recoverTimedOutTasks().catch((error) => console.error('timeout recovery failed', error)), 5 * 60 * 1000);
});
