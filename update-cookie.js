/**
 * withny ログイン Cookie 更新ツール（ローカル PC 用）
 * update-cookie.bat をダブルクリックして使う。
 *
 *   1. 専用プロファイルの Chrome で withny を開く。未ログインなら、普通の Chrome として
 *      開き直すので、人が手でログインしてウィンドウを閉じる
 *      （Google は remote-debugging 付きの Chrome でのログインを拒否するため）
 *   2. ログイン Cookie を読み取り、/api/auth/me で有効か確認
 *   3. GitHub の Secret WITHNY_SESSION_TOKEN を更新（gh CLI を使用）
 *   4. Actions を手動実行し、結果を表示
 *
 * Cookie の値は画面にもファイルにも出さない。
 * `--check` を付けると 3・4 を行わず、ログイン確認だけする。
 */

'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { spawn, spawnSync } = require('node:child_process');
const WebSocket = require('ws');

const REPO = 'nyakanyo0324/withnyPoints';
const WORKFLOW = 'withny-points.yml';
const SECRET = 'WITHNY_SESSION_TOKEN';
const SITE = 'https://www.withny.fun/';
const HOST = 'www.withny.fun';
const UA = // points-snapshot.js と同じ
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 ' +
  '(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36';
// ログイン情報が入るので、公開リポジトリのフォルダの外に置く
const PROFILE = path.join(process.env.LOCALAPPDATA || '', 'withny-cookie-updater', 'chrome-profile');
const PORT_FILE = path.join(PROFILE, 'DevToolsActivePort');
const RUN_TIMEOUT_MS = 10 * 60 * 1000;
const CHECK_ONLY = process.argv.includes('--check');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/* ------------------------------------------------------------- gh CLI */

function findExe(candidates) {
  return candidates.find((p) => p && fs.existsSync(p));
}

function findGh() {
  const dirs = (process.env.PATH || '').split(path.delimiter).filter(Boolean);
  return findExe([
    ...dirs.map((d) => path.join(d, 'gh.exe')),
    path.join(process.env.ProgramFiles || '', 'GitHub CLI', 'gh.exe'),
  ]);
}

function gh(exe, args, input) {
  const r = spawnSync(exe, args, { input, encoding: 'utf8', windowsHide: true });
  if (r.error) throw r.error;
  if (r.status !== 0) throw new Error('gh ' + args.slice(0, 2).join(' ') + ' 失敗: ' + (r.stderr || '').trim());
  return r.stdout.trim();
}

function prepareGh() {
  const exe = findGh();
  if (!exe) {
    throw new Error('GitHub CLI (gh) が見つかりません。PowerShell で次を実行してください:\n' +
      '  winget install --id GitHub.cli\n  （新しい PowerShell を開いて）gh auth login');
  }
  try { gh(exe, ['auth', 'status', '--hostname', 'github.com']); }
  catch (e) { throw new Error('gh が GitHub にログインしていません。PowerShell で gh auth login を実行してください。'); }
  return exe;
}

/* ------------------------------------------------------------- Chrome */

function connect(url) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, { handshakeTimeout: 3000 });
    ws.once('open', () => { ws.on('error', () => {}); resolve(ws); });
    ws.once('error', reject);
  });
}

async function connectFromPortFile() {
  try {
    const [port, wsPath] = fs.readFileSync(PORT_FILE, 'utf8').trim().split(/\r?\n/);
    return await connect('ws://127.0.0.1:' + port + wsPath);
  } catch (e) { return null; }
}

function chromeExe() {
  const exe = findExe([process.env.ProgramFiles, process.env['ProgramFiles(x86)'], process.env.LOCALAPPDATA]
    .filter(Boolean).map((d) => path.join(d, 'Google', 'Chrome', 'Application', 'chrome.exe')));
  if (!exe) throw new Error('Google Chrome が見つかりません。');
  return exe;
}

const BASE_ARGS = [
  '--user-data-dir=' + PROFILE,
  '--no-first-run',
  '--no-default-browser-check',
  '--disable-background-mode', // ウィンドウを閉じたら確実に終了させる
];

async function openChrome() {
  const exe = chromeExe();
  fs.mkdirSync(PROFILE, { recursive: true });
  // 前回の専用 Chrome が開いたままなら、それを使う
  const existing = await connectFromPortFile();
  if (!existing) fs.rmSync(PORT_FILE, { force: true });

  spawn(exe, [
    ...BASE_ARGS,
    '--remote-debugging-port=0', // 空きポートを自動選択（この PC 内からのみ接続可）
    SITE,
  ], { detached: true, stdio: 'ignore' }).unref();
  if (existing) return existing;

  for (let i = 0; i < 60; i++) {
    await sleep(500);
    const ws = await connectFromPortFile();
    if (ws) return ws;
  }
  throw new Error('専用の Chrome に接続できませんでした。開いている専用 Chrome を閉じて、やり直してください。');
}

// Cookie 読み取り用の Chrome を閉じ、完全に終了するまで待つ
async function closeChrome(ws) {
  await cdp(ws, 'Browser.close').catch(() => {});
  ws.terminate();
  for (let i = 0; i < 40; i++) {
    await sleep(500);
    const again = await connectFromPortFile();
    if (!again) { await sleep(2000); return; }
    again.terminate();
  }
  throw new Error('専用の Chrome を閉じられませんでした。手動で閉じて、やり直してください。');
}

// 普通の Chrome として開き、人がログインしてウィンドウを閉じるまで待つ
function manualLogin() {
  return new Promise((resolve, reject) => {
    const t0 = Date.now();
    const child = spawn(chromeExe(), [...BASE_ARGS, SITE], { stdio: 'ignore' });
    child.once('error', reject);
    child.once('exit', () => {
      if (Date.now() - t0 < 3000) {
        reject(new Error('専用の Chrome がすでに開いています。閉じてから、やり直してください。'));
      } else resolve();
    });
  });
}

let nextId = 1;
function cdp(ws, method) {
  return new Promise((resolve, reject) => {
    const id = nextId++;
    const cleanup = () => { clearTimeout(timer); ws.off('message', onMsg); ws.off('close', onClose); };
    const onMsg = (raw) => {
      const m = JSON.parse(raw.toString());
      if (m.id !== id) return;
      cleanup();
      if (m.error) reject(new Error(m.error.message)); else resolve(m.result);
    };
    const onClose = () => { cleanup(); reject(new Error('Chrome が閉じられました。もう一度実行してください。')); };
    const timer = setTimeout(() => { cleanup(); reject(new Error('Chrome が応答しません。')); }, 10000);
    if (ws.readyState !== WebSocket.OPEN) { onClose(); return; }
    ws.on('message', onMsg);
    ws.on('close', onClose);
    ws.send(JSON.stringify({ id, method }));
  });
}

// ブラウザが https://www.withny.fun/api/auth/me と /socket.io/ に送る Cookie だけを選ぶ
function selectCookies(all) {
  const pathOk = (p) => ['/api/auth/me', '/socket.io/'].some(
    (t) => t === p || t.startsWith(p.endsWith('/') ? p : p + '/'));
  const domainOk = (d) => (d.startsWith('.') ? ('.' + HOST).endsWith(d) : d === HOST);
  return all.filter((c) => domainOk(c.domain) && pathOk(c.path));
}

/* ------------------------------------------------------------- withny */

async function isLoggedIn(header) {
  const res = await fetch(SITE + 'api/auth/me', {
    headers: { Cookie: header, 'User-Agent': UA, Accept: 'application/json', Origin: 'https://' + HOST },
    signal: AbortSignal.timeout(15000),
  });
  const text = await res.text();
  if (res.status === 401) return false;
  if (!res.ok) throw new Error('withny の応答が異常です: auth/me ' + res.status);
  try { return !!JSON.parse(text).user; } catch (e) { return false; }
}

// ログイン済みなら Cookie を返す。未ログインなら null
async function readLogin() {
  const ws = await openChrome();
  await sleep(5000); // ページ表示時に Cookie が更新される場合に備える
  const cookies = selectCookies((await cdp(ws, 'Storage.getCookies')).cookies);
  await closeChrome(ws);
  const header = cookies.map((c) => c.name + '=' + c.value).join('; ');
  return header && (await isLoggedIn(header)) ? { header, cookies } : null;
}

function printExpiry(cookies) {
  console.log('Cookie の期限（値は表示しません）:');
  for (const c of cookies) {
    const exp = c.expires > 0 ? new Date(c.expires * 1000).toLocaleString('ja-JP') : 'ブラウザを閉じるまで';
    console.log('  ' + c.name + ' … ' + exp);
  }
}

/* ------------------------------------------------------------- Actions */

async function runWorkflow(exe) {
  const latest = () => JSON.parse(gh(exe, ['run', 'list', '--repo', REPO, '--workflow', WORKFLOW,
    '--event', 'workflow_dispatch', '--limit', '1', '--json', 'databaseId,status,conclusion,url']))[0];
  const before = latest();
  gh(exe, ['workflow', 'run', WORKFLOW, '--repo', REPO]);
  console.log('Actions を実行しました。結果を待っています…');

  const deadline = Date.now() + RUN_TIMEOUT_MS;
  while (Date.now() < deadline) {
    await sleep(5000);
    const run = latest();
    if (!run || (before && run.databaseId === before.databaseId) || run.status !== 'completed') continue;
    if (run.conclusion === 'success') { console.log('✅ 成功しました: ' + run.url); return; }
    throw new Error('Secret は更新済みですが、Actions の結果が ' + run.conclusion + ' でした: ' + run.url);
  }
  throw new Error('Secret は更新済みですが、Actions の完了を確認できませんでした。Actions タブを確認してください。');
}

/* ------------------------------------------------------------- メイン */

async function main() {
  const exe = CHECK_ONLY ? null : prepareGh();
  console.log('専用の Chrome で withny を開きます…');
  console.log('（ログイン状態を確認します。この Chrome は自動で閉じるので、操作しないでください）');
  let login = await readLogin();
  if (!login) {
    console.log('\n→ ログインが必要です。もう一度開く Chrome で withny にログインしてください。');
    console.log('  ログインできたら、その Chrome のウィンドウをすべて閉じてください（ログアウトはしない）。');
    await manualLogin();
    console.log('ログイン状態を確認しています…');
    login = await readLogin();
  }
  if (!login) throw new Error('withny へのログインを確認できませんでした。\n' +
    'ログインしてから閉じたのにこの表示が出る場合は、Chrome を閉じると消える Cookie の可能性があります。\n' +
    'README の「3. withny のログイン Cookie」の手順で、手動で更新してください。');
  const { header, cookies } = login;
  console.log('withny ログイン確認 OK');
  printExpiry(cookies);

  if (CHECK_ONLY) { console.log('--check のため、Secret は更新していません。'); return; }
  gh(exe, ['secret', 'set', SECRET, '--repo', REPO], header); // 値は標準入力で渡す
  console.log('Secret ' + SECRET + ' を更新しました。');
  await runWorkflow(exe);
}

if (require.main === module) {
  main().then(() => process.exit(0), (e) => {
    console.error('\n[ERROR] ' + (e && e.message ? e.message : e));
    process.exit(1);
  });
}

module.exports = { openChrome, closeChrome, manualLogin, cdp };
