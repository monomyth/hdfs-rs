(function () {
  "use strict";

  var REFRESH_MS = 5000;
  var liveRefresh = true;
  var timer = null;
  var lastSample = null;

  function $(id) { return document.getElementById(id); }

  function esc(value) {
    return String(value == null ? "" : value)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  }

  function num(value) {
    var n = Number(value);
    return isFinite(n) ? n : 0;
  }

  function fmtBytes(n) {
    n = num(n);
    var sign = n < 0 ? "-" : "";
    n = Math.abs(n);
    var u = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    var i = 0;
    while (n >= 1024 && i < u.length - 1) { n /= 1024; i += 1; }
    var text = i === 0 ? String(Math.round(n)) : (n >= 100 ? n.toFixed(1) : n.toFixed(2));
    return sign + text + " " + u[i];
  }

  function fmtRate(bytesPerSec) {
    return fmtBytes(bytesPerSec) + "/s";
  }

  function fmtCount(value) { return num(value).toLocaleString("en-US"); }

  function fmtTime(ms) {
    ms = num(ms);
    if (!ms) return "—";
    var tz = "";
    try { tz = " " + (Intl.DateTimeFormat().resolvedOptions().timeZone || ""); } catch (e) { tz = ""; }
    return new Date(ms).toLocaleString("en-US", { hour12: false }) + tz;
  }

  function parseJsonField(value) {
    if (value == null) return null;
    if (typeof value === "object") return value;
    try { return JSON.parse(value); } catch (e) { return null; }
  }

  function showErr(msg) {
    var el = $("alert");
    if (!el) return;
    el.hidden = false;
    el.textContent = msg;
  }

  function rows(pairs) {
    return pairs.map(function (p) {
      return "<tr><th>" + esc(p[0]) + "</th><td>" + (p[1] == null ? "" : p[1]) + "</td></tr>";
    }).join("");
  }

  function allBeans() {
    return fetch("/jmx").then(function (r) {
      if (!r.ok) throw new Error("/jmx " + r.status);
      return r.json();
    }).then(function (doc) { return doc.beans || []; });
  }

  function findBean(beans, prefix) {
    for (var i = 0; i < beans.length; i += 1) {
      var name = String(beans[i].name || "");
      if (name.indexOf(prefix) === 0) return beans[i];
    }
    return {};
  }

  function currentTheme() {
    var set = document.documentElement.getAttribute("data-theme");
    if (set) return set;
    return window.matchMedia && window.matchMedia("(prefers-color-scheme: light)").matches ? "light" : "dark";
  }

  function render() {
    return allBeans().then(function (beans) {
      $("alert").hidden = true;
      var dn = findBean(beans, "Hadoop:service=DataNode,name=DataNodeInfo");
      var activity = findBean(beans, "Hadoop:service=DataNode,name=DataNodeActivity");
      var datasetPrefix = "Hadoop:service=DataNode,name=FSDatasetState-";
      var dataset = findBean(beans, datasetPrefix);
      var uuid = String(dataset.name || "").slice(datasetPrefix.length);
      var host = dn.DatanodeHostname || "";
      var port = dn.DataPort || "";
      $("host-port").textContent = host + (port ? ":" + port : "");
      $("version-line").textContent = dn.Version || "";
      $("dn-uuid").textContent = uuid || "unknown";

      var actors = parseJsonField(dn.BPServiceActorInfo) || [];
      if (!Array.isArray(actors)) actors = [];
      var running = actors.some(function (a) { return String(a.ActorState || "").toUpperCase() === "RUNNING"; });
      var stateLabel = actors.length ? (running ? "RUNNING" : String(actors[0].ActorState || "UNKNOWN")) : "UNKNOWN";
      $("state-badge").innerHTML = "<span class='badge " + esc(stateLabel.toLowerCase()) + "'>" + esc(stateLabel) + "</span>";

      var volumes = parseJsonField(dn.VolumeInfo) || {};
      var names = Object.keys(volumes);
      var used = 0, free = 0, reserved = 0, blocks = 0;
      names.forEach(function (name) {
        var v = volumes[name] || {};
        used += num(v.usedSpace);
        free += num(v.freeSpace);
        reserved += num(v.reservedSpace);
        blocks += num(v.numBlocks);
      });
      if (dataset.DfsUsed != null && !names.length) used = num(dataset.DfsUsed);
      if (dataset.NumBlocks != null && !names.length) blocks = num(dataset.NumBlocks);
      // VolumeInfo already excludes reserved space from freeSpace, so the volume
      // totals describe the space this DataNode can use. FSDatasetState.Capacity
      // is the raw filesystem size and is only a fallback.
      var volumeCapacity = used + free + reserved;
      var capacity = names.length ? volumeCapacity : (dataset.Capacity != null ? num(dataset.Capacity) : volumeCapacity);
      var usedPct = capacity ? used * 100 / capacity : 0;

      var now = Date.now();
      var readRate = null, writeRate = null;
      if (lastSample && now > lastSample.t) {
        var dt = (now - lastSample.t) / 1000;
        readRate = Math.max(0, num(activity.BytesRead) - lastSample.read) / dt;
        writeRate = Math.max(0, num(activity.BytesWritten) - lastSample.written) / dt;
      }
      lastSample = { t: now, read: num(activity.BytesRead), written: num(activity.BytesWritten) };

      $("cards").innerHTML = [
        ["DFS used", fmtBytes(used), usedPct.toFixed(2) + "% of " + fmtBytes(capacity), ""],
        ["Remaining", fmtBytes(free), "", ""],
        ["Blocks", fmtCount(blocks), names.length + " volume(s)", ""],
        ["Xceivers", fmtCount(dn.XceiverCount), "active transfer threads: " + fmtCount(dn.ActiveTransferThreadCount), ""],
        ["Read throughput", readRate == null ? "measuring" : fmtRate(readRate), "total read " + fmtBytes(activity.BytesRead), ""],
        ["Write throughput", writeRate == null ? "measuring" : fmtRate(writeRate), "total written " + fmtBytes(activity.BytesWritten), ""]
      ].map(function (row) {
        return "<div class='card " + row[3] + "'><div class='k'>" + row[0] + "</div><div class='v'>" + row[1] + "</div><div class='s'>" + row[2] + "</div></div>";
      }).join("");

      var started = num(dn.DNStartedTimeInMillis);
      var uptime = started ? Math.max(0, Math.round((now - started) / 1000)) : 0;
      $("overview-table").innerHTML = rows([
        ["Datanode UUID", "<span class='mono'>" + esc(uuid || "unknown") + "</span>"],
        ["Cluster ID", esc(dn.ClusterId)],
        ["State", esc(stateLabel)],
        ["Started", esc(fmtTime(started)) + (started ? " <span class='muted'>(up " + fmtCount(uptime) + " s)</span>" : "")],
        ["Version", esc(dn.Version)],
        ["Software Version", esc(dn.SoftwareVersion)],
        ["Hostname", esc(dn.DatanodeHostname)],
        ["Data Port", esc(dn.DataPort)],
        ["HTTP Port", esc(dn.HttpPort)],
        ["RPC Port", esc(dn.RpcPort)],
        ["Namenode Addresses", "<span class='mono'>" + esc(dn.NamenodeAddresses) + "</span>"],
        ["Security Enabled", String(dn.SecurityEnabled)],
        ["Xceiver Count", fmtCount(dn.XceiverCount)],
        ["Active Transfer Threads", fmtCount(dn.ActiveTransferThreadCount)],
        ["Xmits In Progress", fmtCount(dn.XmitsInProgress)],
        ["Capacity", fmtBytes(capacity)],
        ["DFS Used", fmtBytes(used) + " (" + usedPct.toFixed(2) + "%)"],
        ["Remaining", fmtBytes(free)],
        ["Failed Volumes", fmtCount(dataset.NumFailedVolumes != null ? dataset.NumFailedVolumes : activity.VolumeFailures)]
      ]);

      $("pool-table").innerHTML = actors.map(function (row) {
        var ha = String(row.NamenodeHaState || "").toLowerCase();
        var actor = String(row.ActorState || "").toLowerCase();
        return "<tr>" +
          "<td class='mono'>" + esc(row.NamenodeAddress) + "</td>" +
          "<td><span class='badge " + esc(ha) + "'>" + esc(row.NamenodeHaState) + "</span></td>" +
          "<td class='mono'>" + esc(row.BlockPoolID) + "</td>" +
          "<td><span class='badge " + esc(actor) + "'>" + esc(row.ActorState) + "</span></td>" +
          "<td class='num'>" + esc(row.LastHeartbeat || "0") + " s ago</td>" +
          "<td class='num'>" + esc(row.LastHeartbeatResponseTime || "0") + " s ago</td>" +
          "<td class='num'>" + esc(row.LastBlockReport || "0") + " s ago</td>" +
          "<td class='num'>" + fmtBytes(row.maxBlockReportSize) + " (" + fmtBytes(row.maxDataLength) + ")</td>" +
          "</tr>";
      }).join("") || "<tr><td colspan='8' class='muted'>No block pool actors yet.</td></tr>";

      $("volume-bars").innerHTML = names.map(function (name) {
        var v = volumes[name] || {};
        var cap = num(v.usedSpace) + num(v.freeSpace) + num(v.reservedSpace);
        var pct = cap ? num(v.usedSpace) * 100 / cap : 0;
        var cls = pct >= 90 ? "bad" : (pct >= 75 ? "warn" : "");
        return "<div class='panel'><div class='cap-head'><h3 class='mono'>" + esc(name) + "</h3><div><b>" + pct.toFixed(2) + "%</b> <span class='muted'>used</span></div></div>" +
          "<div class='bar big'><span class='" + cls + "' style='width:" + Math.min(100, pct) + "%'></span></div>" +
          "<div class='legend'><span><i></i>Used <b>" + fmtBytes(v.usedSpace) + "</b></span><span><i class='free'></i>Free <b>" + fmtBytes(v.freeSpace) + "</b></span><span>Reserved <b>" + fmtBytes(v.reservedSpace) + "</b></span><span>Volume capacity <b>" + fmtBytes(cap) + "</b></span><span>Blocks <b>" + fmtCount(v.numBlocks) + "</b></span></div></div>";
      }).join("");

      $("volume-table").innerHTML = names.map(function (name) {
        var v = volumes[name] || {};
        return "<tr>" +
          "<td class='mono'>" + esc(name) + "</td>" +
          "<td>" + esc(v.storageType || "DISK") + "</td>" +
          "<td class='num'>" + fmtBytes(v.usedSpace) + "</td>" +
          "<td class='num'>" + fmtBytes(v.freeSpace) + "</td>" +
          "<td class='num'>" + fmtBytes(v.reservedSpace) + "</td>" +
          "<td class='num'>" + fmtBytes(v.reservedSpaceForReplicas) + "</td>" +
          "<td class='num'>" + (v.numBlocks == null ? "" : fmtCount(v.numBlocks)) + "</td>" +
          "</tr>";
      }).join("") || "<tr><td colspan='7' class='muted'>No volumes reported.</td></tr>";

      $("activity-table").innerHTML = rows([
        ["Bytes read", fmtBytes(activity.BytesRead)],
        ["Bytes written", fmtBytes(activity.BytesWritten)],
        ["Read throughput (recent)", readRate == null ? "measuring" : fmtRate(readRate)],
        ["Write throughput (recent)", writeRate == null ? "measuring" : fmtRate(writeRate)],
        ["Blocks read", fmtCount(activity.BlocksRead)],
        ["Blocks written", fmtCount(activity.BlocksWritten)],
        ["Blocks removed", fmtCount(activity.BlocksRemoved)],
        ["Block reports", fmtCount(activity.BlockReportsNumOps)],
        ["Incremental block reports", fmtCount(activity.IncrementalBlockReportsNumOps)],
        ["Volume failures", fmtCount(activity.VolumeFailures)]
      ]);
      $("updated-at").textContent = fmtTime(now);
    }).catch(function (err) {
      showErr("Failed to load datanode information: " + err.message);
    });
  }

  function setActiveNav() {
    var hash = location.hash || "#overview";
    document.querySelectorAll("nav a.item").forEach(function (a) {
      a.classList.toggle("active", a.getAttribute("href") === hash);
    });
  }

  function schedule() {
    if (timer) { clearInterval(timer); timer = null; }
    if (liveRefresh) timer = setInterval(render, REFRESH_MS);
  }

  $("theme-toggle").addEventListener("click", function () {
    var next = currentTheme() === "dark" ? "light" : "dark";
    document.documentElement.setAttribute("data-theme", next);
    try { localStorage.setItem("hdfs-rs-theme", next); } catch (e) {}
  });
  try { if (localStorage.getItem("hdfs-rs-live-refresh") === "off") liveRefresh = false; } catch (e) {}
  $("live-refresh").checked = liveRefresh;
  $("live-refresh").addEventListener("change", function () {
    liveRefresh = $("live-refresh").checked;
    try { localStorage.setItem("hdfs-rs-live-refresh", liveRefresh ? "on" : "off"); } catch (e) {}
    schedule();
  });
  $("refresh-now").addEventListener("click", render);
  setActiveNav();
  window.addEventListener("hashchange", setActiveNav);
  render();
  schedule();
})();
