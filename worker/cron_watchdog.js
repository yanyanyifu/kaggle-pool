/**
 * Cloudflare cron watchdog for one pooled Kaggle machine.
 *
 * Every minute it decides whether the machine's GitHub Actions keeper should be
 * alive, and re-dispatches it when it is not. All GPU logic stays in keeper.py;
 * this Worker only owns "when may this machine run".
 *
 * Bindings: STATE (KV), GH_TOKEN, REPO, WORKFLOW, MACHINE, POOL_URL, POOL_TOKEN
 * Vars:     WINDOW_START=04:00, WINDOW_END=23:00
 */

const BJ_OFFSET_MIN = 8 * 60;

function bjParts(nowMs) {
  const d = new Date(nowMs + BJ_OFFSET_MIN * 60 * 1000);
  return {
    minutes: d.getUTCHours() * 60 + d.getUTCMinutes(),
    stamp: d.toISOString().slice(0, 16).replace("T", " "),
  };
}

function toMin(hhmm) {
  const [h, m] = hhmm.split(":").map(Number);
  return h * 60 + m;
}

async function poolState(env) {
  if (!env.POOL_URL) return null;
  try {
    const r = await fetch(`${env.POOL_URL}/state`, {
      headers: { authorization: `Bearer ${env.POOL_TOKEN}` },
    });
    return await r.json();
  } catch {
    return null;
  }
}

async function activeRuns(env) {
  const r = await fetch(
    `https://api.github.com/repos/${env.REPO}/actions/workflows/${env.WORKFLOW}/runs?status=in_progress&per_page=1`,
    {
      headers: {
        authorization: `Bearer ${env.GH_TOKEN}`,
        accept: "application/vnd.github+json",
        "user-agent": "cf-kaggle-pool",
      },
    },
  );
  if (!r.ok) return -1;
  const d = await r.json();
  return d.total_count ?? 0;
}

async function dispatch(env) {
  const r = await fetch(
    `https://api.github.com/repos/${env.REPO}/actions/workflows/${env.WORKFLOW}/dispatches`,
    {
      method: "POST",
      headers: {
        authorization: `Bearer ${env.GH_TOKEN}`,
        accept: "application/vnd.github+json",
        "user-agent": "cf-kaggle-pool",
      },
      body: JSON.stringify({ ref: "main" }),
    },
  );
  return r.status;
}

async function tick(env) {
  const now = Date.now();
  const { minutes, stamp } = bjParts(now);
  const inWindow = minutes >= toMin(env.WINDOW_START) && minutes < toMin(env.WINDOW_END);

  const state = (await env.STATE.get("s", "json")) || {};
  const out = { stamp, machine: env.MACHINE, inWindow };

  if (!inWindow) {
    out.action = "idle_outside_window";
    await env.STATE.put("s", JSON.stringify({ ...state, last: out }));
    return out;
  }

  const pool = await poolState(env);
  const holder = pool?.state?.holder ?? null;
  if (holder && holder !== env.MACHINE) {
    out.action = "idle_pool_busy";
    out.holder = holder;
    await env.STATE.put("s", JSON.stringify({ ...state, last: out }));
    return out;
  }

  const running = await activeRuns(env);
  if (running > 0) {
    out.action = "keeper_alive";
    out.running = running;
  } else {
    out.action = "dispatch";
    out.status = await dispatch(env);
    out.running = running;
  }
  await env.STATE.put("s", JSON.stringify({ ...state, last: out, last_dispatch: out.action === "dispatch" ? now : state.last_dispatch }));
  return out;
}

export default {
  async scheduled(_event, env, ctx) {
    ctx.waitUntil(tick(env));
  },
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname === "/run") {
      return new Response(JSON.stringify(await tick(env), null, 2), {
        headers: { "content-type": "application/json" },
      });
    }
    const last = (await env.STATE.get("s", "json")) || {};
    return new Response(JSON.stringify({ machine: env.MACHINE, repo: env.REPO, workflow: env.WORKFLOW, last }, null, 2), {
      headers: { "content-type": "application/json" },
    });
  },
};
