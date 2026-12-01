"""Adjuster chat page for the Saffron Shield claims agent (Databricks App).

The serving endpoint name is never written into this file: it arrives at
runtime through the SERVING_ENDPOINT environment variable, which app.yaml
resolves from the app's serving-endpoint resource (valueFrom). The app
authenticates to Databricks as its own service principal, whose credentials
are injected by the Databricks Apps runtime.

Answers come from the serving endpoint (mode "endpoint"). If the workspace
does not permit that (the agent's on-behalf-of-user authorization preview
is disabled, so the served model cannot run its tools for the caller), the
app falls back to running the same agent in-process as its own service
principal (mode "in_process") - the permitted fallback.
"""

import os

import requests
from databricks.sdk import WorkspaceClient
from flask import Flask, jsonify, render_template_string, request

app = Flask(__name__)

# from the app's own configuration (app.yaml -> valueFrom), never from code
SERVING_ENDPOINT = os.environ["SERVING_ENDPOINT"]

# the champion system prompt ships with the app source
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "system_prompt.md")) as f:
    SYSTEM_PROMPT = f.read()

# app runtime hint (appended to the champion prompt): keep identifiers exact,
# so the agent never shortens or lowercases an id when calling a tool
SYSTEM_PROMPT += (
    "\n\nRuntime notes: claim ids look like CLM-10042; when the user mentions a "
    "claim, pass the id exactly as written into the tool's claim_id argument "
    "(never shortened, lowercased, or re-formatted). If a tool returns no rows, "
    "retry once with the id exactly as the user wrote it before concluding "
    "there is no data."
)

PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Saffron Shield &middot; Claims Agent</title>
<style>
  body { font-family: system-ui, -apple-system, sans-serif; background: #faf7f2; margin: 0; }
  header { background: #7a1f2b; color: #fff; padding: 18px 24px; }
  header h1 { margin: 0; font-size: 20px; letter-spacing: .4px; }
  header p { margin: 4px 0 0; opacity: .85; font-size: 13px; }
  main { max-width: 760px; margin: 24px auto; padding: 0 16px; }
  #log { display: flex; flex-direction: column; gap: 10px; margin-bottom: 12px; }
  .msg { padding: 10px 14px; border-radius: 12px; max-width: 85%; white-space: pre-wrap; line-height: 1.45; }
  .user { align-self: flex-end; background: #7a1f2b; color: #fff; }
  .bot { align-self: flex-start; background: #fff; border: 1px solid #e3dcd2; }
  form { display: flex; gap: 8px; }
  input[type=text] { flex: 1; padding: 12px 14px; border: 1px solid #e3dcd2; border-radius: 8px; font-size: 15px; }
  button { padding: 12px 22px; background: #7a1f2b; color: #fff; border: none; border-radius: 8px; cursor: pointer; }
  .hint { color: #9b8f85; font-size: 12px; text-align: center; margin-top: 10px; }
  .trace { align-self: flex-start; font-size: 11px; color: #6b625a; max-width: 85%; }
  .trace pre { white-space: pre-wrap; background: #fff; border: 1px dashed #e3dcd2; padding: 8px; border-radius: 8px; }
</style>
</head>
<body>
<header>
  <h1>Saffron Shield &middot; Claims Agent</h1>
  <p>Ask about a claim's status, what the policy says, or what is payable.</p>
</header>
<main>
  <div id="log"></div>
  <form id="f" onsubmit="return send(event)">
    <input id="q" type="text" placeholder="e.g. What is the status of claim CLM-10042?" autocomplete="off">
    <button>Send</button>
  </form>
  <p class="hint">Answers come from the Saffron Shield claims and policy data only.</p>
</main>
<script>
  const log = document.getElementById("log");
  function bubble(text, cls) {
    const d = document.createElement("div");
    d.className = "msg " + cls;
    d.textContent = text;
    log.appendChild(d);
    window.scrollTo(0, document.body.scrollHeight);
    return d;
  }
  async function send(ev) {
    ev.preventDefault();
    const q = document.getElementById("q");
    const text = q.value.trim();
    if (!text) return false;
    q.value = "";
    bubble(text, "user");
    const b = bubble("Thinking...", "bot");
    try {
      const r = await fetch("/chat", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ question: text })
      });
      const j = await r.json();
      b.textContent = (j.answer || "(no answer)") + (j.mode ? "   [" + j.mode + "]" : "");
      if (j.trace && j.trace.length) {
        const d = document.createElement("details");
        d.className = "trace";
        d.innerHTML = "<summary>trace</summary>";
        const pre = document.createElement("pre");
        pre.textContent = j.trace.join("\n");
        d.appendChild(pre);
        log.appendChild(d);
        window.scrollTo(0, document.body.scrollHeight);
      }
    } catch (err) {
      b.textContent = "The agent is unavailable: " + err;
    }
    return false;
  }
</script>
</body>
</html>
"""


@app.get("/")
def home():
    return render_template_string(PAGE)


def _client():
    # authenticates as the app's service principal (platform-injected credentials)
    try:
        return WorkspaceClient(http_timeout_seconds=600)
    except TypeError:
        return WorkspaceClient()


def _answer_via_endpoint(question):
    ws = _client()
    host = os.environ["DATABRICKS_HOST"].rstrip("/")
    rr = requests.post(
        host + "/serving-endpoints/{}/invocations".format(SERVING_ENDPOINT),
        headers=ws.config.authenticate(),  # platform-injected credentials
        json={"messages": [{"role": "user", "content": question}]},
        timeout=600,
    )
    if rr.status_code != 200:
        raise RuntimeError("{}: {}".format(rr.status_code, rr.text[:200]))
    preds = rr.json().get("predictions", {})
    answer = preds.get("content")
    if not answer and preds.get("messages"):
        answer = preds["messages"][-1].get("content")
    if not answer:
        raise RuntimeError("the endpoint returned no answer")
    return answer


def _answer_in_process(question):
    # the permitted fallback: the same agent, run inside the app as its own
    # service principal (UC-function tools + the workspace LLM endpoint)
    from databricks_langchain import ChatDatabricks, UCFunctionToolkit
    from langchain.agents import create_agent
    from unitycatalog.ai.core.databricks import DatabricksFunctionClient

    ws = _client()
    uc_client = DatabricksFunctionClient(ws)
    tk = UCFunctionToolkit(function_names=[
        "claims.genai.lookup_claim", "claims.genai.plan_at",
        "claims.genai.search_policy", "claims.genai.compute_payable"],
        client=uc_client)
    tools = list(tk.tools)
    for t in tools:
        t.name = t.name.replace("__", "_")
    llm = ChatDatabricks(endpoint="databricks-meta-llama-3-3-70b-instruct", temperature=0)
    agent = create_agent(llm, tools=tools, system_prompt=SYSTEM_PROMPT)
    out = agent.invoke({"messages": [{"role": "user", "content": question}]})
    trace = []
    # the exact identity the app runs as: the gold row filter
    # (claims.gov.claims_state_filter) matches on SESSION_USER(), so this
    # value must be whitelisted in claims.gov.admin_users / user_states
    try:
        sess_user = uc_client.spark.sql("SELECT SESSION_USER() AS u").collect()[0][0]
        trace.append("session_user: {}".format(sess_user))
    except Exception as _e:
        trace.append("session_user: <error: {}>".format(_e))
    for m in out["messages"][1:]:
        if isinstance(m, dict):
            role = m.get("type") or m.get("role")
            content, calls = m.get("content"), m.get("tool_calls") or []
        else:
            role = getattr(m, "type", type(m).__name__)
            content = getattr(m, "content", None)
            calls = getattr(m, "tool_calls", None) or []
        for tc in calls:
            tname = tc.get("name") if isinstance(tc, dict) else getattr(tc, "name", "?")
            targs = tc.get("args") if isinstance(tc, dict) else getattr(tc, "args", {})
            trace.append("call {}({})".format(tname, targs))
        if content:
            trace.append("{}: {}".format(role, str(content)[:400]))
    for line in trace:
        app.logger.warning("agent trace | %s", line)
    last = out["messages"][-1]
    answer = last["content"] if isinstance(last, dict) else last.content
    return answer, trace


@app.post("/chat")
def chat():
    data = request.get_json(silent=True) or {}
    question = (data.get("question") or "").strip()
    if not question:
        return jsonify({"answer": "Please type a question about a Saffron Shield claim or policy."}), 400

    try:
        return jsonify({"answer": _answer_via_endpoint(question), "mode": "endpoint"})
    except Exception as exc:
        app.logger.warning("endpoint mode failed (%s); using the in_process fallback", exc)
    try:
        answer, trace = _answer_in_process(question)
        return jsonify({"answer": answer, "mode": "in_process", "trace": trace})
    except Exception as exc:
        return jsonify({"answer": "The claims agent could not be reached: {}".format(exc)}), 502
