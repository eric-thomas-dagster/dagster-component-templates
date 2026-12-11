// Used by test_dashboard.py::test_warehouse_adapters_speak_each_documented_protocol (node live_warehouse_mocks.js <dir>).
// Runs the GENERATED api/_dashsql.js of each dialect against a mock that follows that API's documented protocol,
// checking what the adapter sends (auth, SQL, parameters) and what it makes of the answers.
const http = require("http"), crypto = require("crypto"), zlib = require("zlib"), fs = require("fs"), path = require("path"), assert = require("assert");
const root = process.argv[2];
const { privateKey, publicKey } = crypto.generateKeyPairSync("rsa", { modulusLength: 2048 });
const PEM = privateKey.export({ type: "pkcs8", format: "pem" });
const FP = "SHA256:" + crypto.createHash("sha256").update(publicKey.export({ type: "spki", format: "der" })).digest("base64");
const log = [];

function verifyJwt(tok) {
  const [h, b, sig] = tok.split(".");
  assert(crypto.createVerify("RSA-SHA256").update(h + "." + b).verify(publicKey, Buffer.from(sig, "base64url")), "JWT signature");
  return JSON.parse(Buffer.from(b, "base64url").toString());
}
function serve(handler) {
  return new Promise((res) => {
    const srv = http.createServer((req, rsp) => {
      let body = ""; req.on("data", (c) => (body += c));
      req.on("end", () => { try { handler(req, rsp, body); } catch (e) { rsp.statusCode = 599; rsp.end(JSON.stringify({ message: "mock assertion: " + e.message })); } });
    }).listen(0, "127.0.0.1", () => res(srv));
  });
}
function load(name, port) {  // the generated file, pointed at the mock
  const src = path.join(root, name, "api", "_dashsql.js"), dst = path.join(root, name, "api", "_dashsql.test.js");
  let s = fs.readFileSync(src, "utf8");
  s = s.replace('"connection": {', `"connection": {\n    "_base": "http://127.0.0.1:${port}",`);
  fs.writeFileSync(dst, s);
  delete require.cache[dst];
  return require(dst);
}
const json = (rsp, code, d, gzip) => {
  rsp.statusCode = code; rsp.setHeader("content-type", "application/json");
  if (gzip) { rsp.setHeader("content-encoding", "gzip"); rsp.end(zlib.gzipSync(JSON.stringify(d))); } else rsp.end(JSON.stringify(d));
};

async function snowflake() {
  let polls = 0, sql = null;
  const srv = await serve((req, rsp, body) => {
    const claims = verifyJwt(req.headers.authorization.replace("Bearer ", ""));
    assert.strictEqual(claims.iss, "MYORG-MYACCOUNT.DASH_READER." + FP); assert.strictEqual(claims.sub, "MYORG-MYACCOUNT.DASH_READER");
    assert(claims.exp - claims.iat <= 3600); assert.strictEqual(req.headers["x-snowflake-authorization-token-type"], "KEYPAIR_JWT");
    assert(req.headers["user-agent"]);
    if (req.method === "POST") {
      const b = JSON.parse(body); sql = b.statement;
      assert.deepStrictEqual(b.bindings, { 1: { type: "TEXT", value: "2026-12-01" }, 2: { type: "TEXT", value: "2026-12-07" } });
      assert.strictEqual(b.warehouse, "DASH_WH"); assert.strictEqual(b.role, "DASH_RO"); assert.strictEqual(b.schema, "PUBLIC");
      return json(rsp, 202, { code: "333334", statementHandle: "h1", statementStatusUrl: "/api/v2/statements/h1" });
    }
    if (req.url.includes("partition=1")) return json(rsp, 200, { data: [["3", "0.25", "dbt_build", "true", "20431", "1765278000.000000000", "1765278000.000000000 1500"]] }, true);
    if (++polls < 2) return json(rsp, 202, { code: "333334", statementHandle: "h1", statementStatusUrl: "/api/v2/statements/h1" });
    json(rsp, 200, { code: "090001", statementHandle: "h1", resultSetMetaData: { numRows: 3, format: "jsonv2",
      rowType: ["RUN_ID:FIXED", "CREDITS:REAL", "JOB:TEXT", "OK:BOOLEAN", "DAY:DATE", "STARTED_AT:TIMESTAMP_NTZ", "TZ_TS:TIMESTAMP_TZ"].map((x) => ({ name: x.split(":")[0], type: x.split(":")[1] })),
      partitionInfo: [{ rowCount: 2 }, { rowCount: 1 }] },
      data: [["1", "1.5", "web_scrape", "false", "20433", "1765462337.123000000", "1765462337.000000000 1140"], ["2", null, null, null, null, null, null]] });
  });
  const m = load("snowflake", srv.address().port), d = await m.runQuery("2026-12-01", "2026-12-07");
  srv.close();
  assert.strictEqual(sql, 'SELECT started_at, job, status, credits FROM ops.runs WHERE started_at >= ?::DATE AND started_at < DATEADD(day, 1, ?::DATE) ORDER BY started_at DESC LIMIT 5001');
  assert.deepStrictEqual(d.columns, ["RUN_ID", "credits", "job", "OK", "DAY", "started_at", "TZ_TS"]);  // tile names come back in the tiles' case
  assert.deepStrictEqual(d.types, { RUN_ID: "number", credits: "number", job: "text", OK: "text", DAY: "time", started_at: "time", TZ_TS: "time" });
  assert.deepStrictEqual(d.rows[0], [1, 1.5, "web_scrape", "false", "2025-12-11T00:00:00Z", "2025-12-11T14:12:17Z", "2025-12-11T14:12:17Z"]);
  assert.deepStrictEqual(d.rows[1], [2, null, null, null, null, null, null]);
  assert.deepStrictEqual(d.rows[2], [3, 0.25, "dbt_build", "true", "2025-12-09T00:00:00Z", "2025-12-09T11:00:00Z", "2025-12-09T11:00:00Z"]);
  assert.strictEqual(polls, 2);
  log.push(`snowflake: JWT (iss with key fingerprint) verified, 202 polled twice, gzip partition 2 fetched, ${d.rows.length} rows, dates/timestamps/booleans decoded`);
}

async function bigquery() {
  let gets = 0, sql = null;
  const srv = await serve((req, rsp, body) => {
    const claims = verifyJwt(req.headers.authorization.replace("Bearer ", ""));
    assert.strictEqual(claims.aud, "https://bigquery.googleapis.com/"); assert.strictEqual(claims.iss, "dash@my-proj.iam.gserviceaccount.com");
    if (req.method === "POST") {
      assert.strictEqual(req.url, "/bigquery/v2/projects/my-proj/queries");
      const b = JSON.parse(body); sql = b.query;
      assert.strictEqual(b.useLegacySql, false); assert.strictEqual(b.maximumBytesBilled, "2000000000"); assert.strictEqual(b.location, "US");
      assert.strictEqual(b.formatOptions.useInt64Timestamp, true);
      assert.deepStrictEqual(b.queryParameters, [{ name: "from", parameterType: { type: "DATE" }, parameterValue: { value: "2026-12-01" } }]);
      return json(rsp, 200, { jobComplete: false, jobReference: { projectId: "my-proj", jobId: "job1", location: "US" } });
    }
    const u = new URL(req.url, "http://x"); gets++;
    assert(u.pathname === "/bigquery/v2/projects/my-proj/queries/job1" && u.searchParams.get("location") === "US");
    const schema = { fields: [{ name: "started_at", type: "TIMESTAMP" }, { name: "job", type: "STRING" }, { name: "credits", type: "NUMERIC" },
                              { name: "n", type: "INT64" }, { name: "d", type: "DATE" }, { name: "dt", type: "DATETIME" }, { name: "ok", type: "BOOL" }, { name: "tags", type: "STRING", mode: "REPEATED" }] };
    if (!u.searchParams.get("pageToken")) return json(rsp, 200, { jobComplete: true, jobReference: { jobId: "job1" }, schema, pageToken: "p2",
      rows: [{ f: [{ v: "1765462337123456" }, { v: "web_scrape" }, { v: "1.25" }, { v: "42" }, { v: "2026-12-11" }, { v: "2026-12-11T14:12:17.654321" }, { v: "true" }, { v: [{ v: "a" }] }] }] });
    json(rsp, 200, { jobComplete: true, schema, rows: [{ f: [{ v: null }, { v: "x" }, { v: null }, { v: "7" }, { v: null }, { v: null }, { v: "false" }, { v: [] }] }] });
  });
  process.env.GOOGLE_SERVICE_ACCOUNT_JSON = JSON.stringify({ type: "service_account", client_email: "dash@my-proj.iam.gserviceaccount.com", private_key: PEM, private_key_id: "k1" });
  const m = load("bigquery", srv.address().port), d = await m.runQuery("2026-12-01", "");
  srv.close();
  assert.strictEqual(sql, "SELECT `started_at`, `job`, `status`, `credits` FROM `my-proj.ops.runs` WHERE CAST(`started_at` AS DATE) >= @from ORDER BY `started_at` DESC LIMIT 5001");
  assert.deepStrictEqual(d.types, { started_at: "time", job: "text", credits: "number", n: "number", d: "time", dt: "time", ok: "text", tags: "text" });
  assert.deepStrictEqual(d.rows[0], ["2025-12-11T14:12:17Z", "web_scrape", 1.25, 42, "2026-12-11T00:00:00Z", "2026-12-11T14:12:17Z", "true", '[{"v":"a"}]']);
  assert.deepStrictEqual(d.rows[1], [null, "x", null, 7, null, null, "false", "[]"]);
  assert.strictEqual(gets, 2);
  log.push(`bigquery: self-signed JWT verified, jobComplete=false polled, pageToken followed, int64 µs timestamps and DATETIME decoded`);
}

async function databricks(name, m2m) {
  let sql = null, params = null, tokenCalls = 0;
  const srv = await serve((req, rsp, body) => {
    if (req.url === "/oidc/v1/token") {
      tokenCalls++;
      assert.strictEqual(req.headers.authorization, "Basic " + Buffer.from("cid:csecret").toString("base64"));
      assert.strictEqual(body, "grant_type=client_credentials&scope=all-apis");
      return json(rsp, 200, { access_token: "m2m-token", token_type: "Bearer", expires_in: 3600 });
    }
    assert.strictEqual(req.headers.authorization, "Bearer " + (m2m ? "m2m-token" : "dapi-test-token"));
    if (req.method === "POST") {
      const b = JSON.parse(body); sql = b.statement; params = b.parameters;
      assert.strictEqual(b.warehouse_id, "wh123"); assert.strictEqual(b.disposition, "INLINE"); assert.strictEqual(b.on_wait_timeout, "CANCEL");
      assert(/^\d+s$/.test(b.wait_timeout) && parseInt(b.wait_timeout) >= 5 && parseInt(b.wait_timeout) <= 50);
      if (!m2m) { assert.strictEqual(b.catalog, "main"); assert.strictEqual(b.schema, "ops"); }
      return json(rsp, 200, { statement_id: "s1", status: { state: "RUNNING" } });
    }
    if (req.url === "/api/2.0/sql/statements/s1") return json(rsp, 200, { statement_id: "s1", status: { state: "SUCCEEDED" },
      manifest: { format: "JSON_ARRAY", schema: { columns: [{ name: "started_at", type_name: "TIMESTAMP" }, { name: "job", type_name: "STRING" },
        { name: "credits", type_name: "DECIMAL" }, { name: "n", type_name: "LONG" }, { name: "d", type_name: "DATE" }, { name: "ok", type_name: "BOOLEAN" }] }, truncated: false },
      result: { chunk_index: 0, data_array: [["2026-12-11T14:12:17.123Z", "web_scrape", "1.50", "42", "2026-12-11", "true"]], next_chunk_index: 1,
                next_chunk_internal_link: "/api/2.0/sql/statements/s1/result/chunks/1" } });
    if (req.url === "/api/2.0/sql/statements/s1/result/chunks/1") return json(rsp, 200, { chunk_index: 1, data_array: [["2026-12-10 09:00:00", null, null, "7", null, "false"]] });
    json(rsp, 404, { message: "unexpected " + req.url });
  });
  process.env.DATABRICKS_TOKEN = "dapi-test-token"; process.env.DBX_CLIENT_ID = "cid"; process.env.DBX_CLIENT_SECRET = "csecret";
  const m = load(name, srv.address().port), d = await m.runQuery("2026-12-01", "2026-12-07");
  srv.close();
  assert.strictEqual(sql, "SELECT `started_at`, `job`, `status`, `credits` FROM `ops`.`runs` WHERE `started_at` >= :from AND `started_at` < date_add(:to, 1) ORDER BY `started_at` DESC LIMIT 5001");
  assert.deepStrictEqual(params, [{ name: "from", value: "2026-12-01", type: "DATE" }, { name: "to", value: "2026-12-07", type: "DATE" }]);
  assert.deepStrictEqual(d.rows, [["2026-12-11T14:12:17Z", "web_scrape", 1.5, 42, "2026-12-11T00:00:00Z", "true"], ["2026-12-10T09:00:00Z", null, null, 7, null, "false"]]);
  assert.strictEqual(tokenCalls, m2m ? 1 : 0);
  log.push(`${name}: ${m2m ? "OAuth M2M token exchanged, " : "token auth, "}RUNNING polled, chunk 2 followed, timestamps in both formats decoded`);
}

async function databricksFailure() {
  const srv = await serve((req, rsp) => json(rsp, 200, { statement_id: "s1", status: { state: "FAILED", error: { message: "[TABLE_OR_VIEW_NOT_FOUND] ops.runs" } } }));
  const m = load("databricks", srv.address().port);
  await assert.rejects(() => m.runQuery("", ""), /TABLE_OR_VIEW_NOT_FOUND/);
  srv.close();
  log.push("databricks: a FAILED statement surfaces its error message");
}

(async () => {
  process.env.SNOWFLAKE_PRIVATE_KEY = PEM.replace(/\n/g, "\\n");  // as hosts often store it: one line with \n escapes
  await snowflake(); await bigquery(); await databricks("databricks", false); await databricks("databricks_m2m", true); await databricksFailure();
  console.log(log.join("\n")); console.log("ALL MOCK CHECKS PASSED"); process.exitCode = 0;
})().catch((e) => { console.error("FAILED:", e.message); process.exit(1); });
