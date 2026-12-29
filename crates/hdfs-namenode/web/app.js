(function () {
  "use strict";

  var page = document.body.getAttribute("data-page") || "overview";
  var REFRESH_MS = 5000;
  var liveRefresh = true;
  var timer = null;
  var currentTab = "#overview";
  var dnFilter = "";
  var browsePath = "/";
  var browseList = [];
  var browseSort = { key: "name", dir: 1 };
  var nodeSort = {};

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

  function fmtPct(value) {
    return num(value).toFixed(2) + "%";
  }

  function fmtCount(value) {
    return num(value).toLocaleString("en-US");
  }

  function fmtTime(ms) {
    ms = num(ms);
    if (!ms) return "—";
    var d = new Date(ms);
    var tz = "";
    try { tz = " " + (Intl.DateTimeFormat().resolvedOptions().timeZone || ""); } catch (e) { tz = ""; }
    return d.toLocaleString("en-US", { hour12: false }) + tz;
  }

  function bean(name) {
    return fetch("/jmx?qry=" + encodeURIComponent(name)).then(function (r) {
      if (!r.ok) throw new Error("/jmx " + r.status);
      return r.json();
    }).then(function (doc) { return (doc.beans && doc.beans[0]) || {}; });
  }

  function showErr(msg) {
    var el = $("alert");
    if (!el) return;
    el.hidden = false;
    el.textContent = msg;
  }

  function clearErr() {
    var el = $("alert");
    if (el) el.hidden = true;
  }

  function parseJsonField(value) {
    if (value == null) return {};
    if (typeof value === "object") return value;
    try { return JSON.parse(value); } catch (e) { return {}; }
  }

  function rows(pairs) {
    return pairs.map(function (p) {
      return "<tr><th>" + esc(p[0]) + "</th><td>" + (p[1] == null ? "" : p[1]) + "</td></tr>";
    }).join("");
  }

  function markUpdated() {
    var el = $("updated-at");
    if (el) el.textContent = fmtTime(Date.now());
  }

  /* ---------- theme ---------- */
  function currentTheme() {
    var set = document.documentElement.getAttribute("data-theme");
    if (set) return set;
    return window.matchMedia && window.matchMedia("(prefers-color-scheme: light)").matches ? "light" : "dark";
  }
  function bindTheme() {
    document.querySelectorAll("[id^=theme-toggle]").forEach(function (btn) {
      btn.addEventListener("click", function () {
        var next = currentTheme() === "dark" ? "light" : "dark";
        document.documentElement.setAttribute("data-theme", next);
        try { localStorage.setItem("hdfs-rs-theme", next); } catch (e) {}
      });
    });
  }

  /* ---------- sorting ---------- */
  function bindSortable() {
    document.querySelectorAll("table.sortable-table th.sortable").forEach(function (th) {
      th.setAttribute("tabindex", "0");
      function activate() {
        var table = th.closest("table");
        var key = th.getAttribute("data-sort");
        var state = table.id === "browse-table-el" ? browseSort : (nodeSort[table.id] = nodeSort[table.id] || { key: "name", dir: 1 });
        if (state.key === key) state.dir = -state.dir; else { state.key = key; state.dir = 1; }
        if (table.id === "browse-table-el") renderBrowseRows(); else renderNodeTables();
      }
      th.addEventListener("click", activate);
      th.addEventListener("keydown", function (ev) {
        if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); activate(); }
      });
    });
  }

  function markSort(table, state) {
    table.querySelectorAll("th.sortable").forEach(function (th) {
      if (th.getAttribute("data-sort") === state.key) {
        th.setAttribute("aria-sort", state.dir > 0 ? "ascending" : "descending");
      } else {
        th.removeAttribute("aria-sort");
      }
    });
  }

  function compare(a, b, type, dir) {
    if (type === "num") return (num(a) - num(b)) * dir;
    return String(a == null ? "" : a).localeCompare(String(b == null ? "" : b), undefined, { numeric: true, sensitivity: "base" }) * dir;
  }

  /* ---------- overview ---------- */
  function renderOverview() {
    return Promise.all([
      bean("Hadoop:service=NameNode,name=NameNodeInfo"),
      bean("Hadoop:service=NameNode,name=NameNodeStatus"),
      bean("Hadoop:service=NameNode,name=FSNamesystemState"),
      bean("Hadoop:service=NameNode,name=FSNamesystem"),
      bean("Hadoop:service=NameNode,name=ReplicatedBlocksState"),
      bean("Hadoop:service=NameNode,name=ECBlockGroupsState"),
      bean("Hadoop:service=NameNode,name=BlockStats"),
      bean("java.lang:type=Memory"),
      fetch("/conf").then(function (r) { return r.text(); })
    ]).then(function (parts) {
      clearErr();
      var nn = parts[0], st = parts[1], fs = parts[2], fsn = parts[3], repl = parts[4], ec = parts[5], blocks = parts[6], mem = parts[7], conf = parts[8];
      var heap = mem.HeapMemoryUsage || {};
      var nonheap = mem.NonHeapMemoryUsage || {};
      var state = String(st.State || "unknown");
      $("title-state").innerHTML = "<span class='badge " + esc(state.toLowerCase()) + "'>" + esc(state) + "</span>";
      var safemodeText = String(nn.Safemode || "");
      var inSafe = safemodeText !== "" && !/off/i.test(safemodeText);
      $("safemode-badge").innerHTML = inSafe ? "<span class='badge safemode'>SafeMode</span>" : "";
      $("host").textContent = st.HostAndPort || "";

      var total = num(nn.Total != null ? nn.Total : fs.CapacityTotal);
      var dfsUsed = num(nn.Used != null ? nn.Used : fs.CapacityUsed);
      var free = num(nn.Free != null ? nn.Free : fs.CapacityRemaining);
      var nonDfs = num(nn.NonDfsUsedSpace);
      // Hadoop reports non-DFS used separately; when it is missing, derive it from the gap.
      if (!nonDfs && total > dfsUsed + free) nonDfs = total - dfsUsed - free;
      var usedAll = dfsUsed + nonDfs;
      var pctUsed = total ? usedAll * 100 / total : 0;
      var pctDfs = total ? dfsUsed * 100 / total : 0;
      var pctNon = total ? nonDfs * 100 / total : 0;
      $("cap-used-pct").textContent = fmtPct(pctUsed);
      $("cap-dfs").style.width = Math.min(100, pctDfs) + "%";
      $("cap-dfs").className = pctUsed >= 90 ? "bad" : (pctUsed >= 75 ? "warn" : "");
      $("cap-nondfs").style.width = Math.min(100 - Math.min(100, pctDfs), pctNon) + "%";
      $("cap-dfs-text").textContent = fmtBytes(dfsUsed) + " (" + fmtPct(pctDfs) + ")";
      $("cap-nondfs-text").textContent = fmtBytes(nonDfs) + " (" + fmtPct(pctNon) + ")";
      $("cap-free-text").textContent = fmtBytes(free) + " (" + fmtPct(total ? free * 100 / total : 0) + ")";
      $("cap-total-text").textContent = fmtBytes(total);

      var missing = fsn.MissingBlocks != null ? fsn.MissingBlocks : nn.NumberOfMissingBlocks;
      var corrupt = fsn.CorruptBlocks != null ? fsn.CorruptBlocks : (repl.CorruptReplicatedBlocks || 0);
      var under = fs.UnderReplicatedBlocks != null ? fs.UnderReplicatedBlocks : fsn.UnderReplicatedBlocks;
      var dead = num(fs.NumDeadDataNodes);
      $("cards").innerHTML = [
        ["Files and directories", fmtCount(fs.FilesTotal), "", ""],
        ["Blocks", fmtCount(fs.BlocksTotal), "", ""],
        ["Live DataNodes", fmtCount(fs.NumLiveDataNodes), "of " + fmtCount(num(fs.NumLiveDataNodes) + dead) + " nodes", ""],
        ["Dead DataNodes", fmtCount(dead), "", dead ? "bad" : ""],
        ["Missing blocks", fmtCount(missing), "", num(missing) ? "bad" : ""],
        ["Corrupt blocks", fmtCount(corrupt), "", num(corrupt) ? "bad" : ""],
        ["Under-replicated blocks", fmtCount(under), "", num(under) ? "warn" : ""]
      ].map(function (row) {
        return "<div class='card " + row[3] + "'><div class='k'>" + row[0] + "</div><div class='v'>" + row[1] + "</div>" +
          (row[2] ? "<div class='s'>" + row[2] + "</div>" : "") + "</div>";
      }).join("");

      $("namespace-table").innerHTML = rows([
        ["Files and directories", fmtCount(fs.FilesTotal)],
        ["Blocks", fmtCount(fs.BlocksTotal)],
        ["Missing blocks", fmtCount(missing)],
        ["Corrupt blocks", fmtCount(corrupt)],
        ["Under-replicated blocks", fmtCount(under)],
        ["Low redundancy blocks", fmtCount(fs.LowRedundancyBlocks)],
        ["Corrupt files", fmtCount(nn.CorruptFilesCount)],
        ["Pending deletion blocks", fmtCount(fs.PendingDeletionBlocks)],
        ["Pending replication blocks", fmtCount(fs.PendingReplicationBlocks)],
        ["Snapshottable directories", fmtCount(nn.NumberOfSnapshottableDirs)]
      ]);

      var journal = parseJsonField(nn.JournalTransactionInfo);
      var ns = "";
      var nnid = "";
      conf.replace(/<property><name>([^<]+)<\/name><value>([^<]*)<\/value>/g, function (_, k, v) {
        if (k === "dfs.nameservice.id" || k === "dfs.nameservices") ns = ns || v;
        if (k === "dfs.ha.namenode.id") nnid = v;
        return "";
      });
      $("ha-line").textContent = (ns && nnid) ? ("Namespace: " + ns + "  Namenode ID: " + nnid) : "Non-HA or nameservice id is unset.";
      $("cluster-table").innerHTML = rows([
        ["Cluster ID", esc(nn.ClusterId)],
        ["Block Pool ID", esc(nn.BlockPoolId)],
        ["HA state", esc(state)],
        ["Started", esc(fmtTime(nn.NNStartedTimeInMillis))],
        ["Version", esc(nn.Version)],
        ["Software version", esc(nn.SoftwareVersion)],
        ["Compiled", esc(nn.CompileInfo)],
        ["Security", st.SecurityEnabled ? "on" : "off"],
        ["Last checkpoint", esc(fmtTime(fsn.LastCheckpointTime))],
        ["Last applied transaction ID", esc(journal.LastAppliedOrWrittenTxId)],
        ["Last HA transition", esc(fmtTime(st.LastHATransitionTime))]
      ]);

      nodeData.live = parseJsonField(nn.LiveNodes);
      nodeData.dead = parseJsonField(nn.DeadNodes);
      renderNodeTables();

      var dirs = parseJsonField(nn.NameDirStatuses);
      var usage = parseJsonField(nn.NodeUsage).nodeUsage || {};
      var journals = parseJsonField(nn.NameJournalStatus);
      if (!Array.isArray(journals)) journals = [];
      $("overview-table").innerHTML = rows([
        ["Started", esc(fmtTime(nn.NNStartedTimeInMillis))],
        ["Version", esc(nn.Version)],
        ["Compiled", esc(nn.CompileInfo)],
        ["Cluster ID", esc(nn.ClusterId)],
        ["Block Pool ID", esc(nn.BlockPoolId)],
        ["Security", st.SecurityEnabled ? "on" : "off"],
        ["Safemode", esc(nn.Safemode || "Safemode is off.")],
        ["Heap Memory", fmtBytes(heap.used) + " used of " + fmtBytes(heap.committed) + ". Max " + (num(heap.max) < 0 ? "unbounded" : fmtBytes(heap.max))],
        ["Non Heap Memory", fmtBytes(nonheap.used) + " used of " + fmtBytes(nonheap.committed)],
        ["Configured Capacity", fmtBytes(nn.Total)],
        ["Configured Remote Capacity", fmtBytes(nn.ProvidedCapacity)],
        ["DFS Used", fmtBytes(nn.Used) + " (" + fmtPct(nn.PercentUsed) + ")"],
        ["Non DFS Used", fmtBytes(nn.NonDfsUsedSpace)],
        ["DFS Remaining", fmtBytes(nn.Free) + " (" + fmtPct(nn.PercentRemaining) + ")"],
        ["Block Pool Used", fmtBytes(nn.BlockPoolUsedSpace) + " (" + fmtPct(nn.PercentBlockPoolUsed) + ")"],
        ["DataNode usage min / median / max / stdDev", [usage.min, usage.median, usage.max, usage.stdDev].map(function (v) { return esc(v == null ? "0.00%" : v); }).join(" / ")],
        ["Live nodes", fmtCount(fs.NumLiveDataNodes) + " (Decommissioned: " + fmtCount(fs.NumDecomLiveDataNodes) + ", In Maintenance: " + fmtCount(fs.NumInMaintenanceLiveDataNodes) + ")"],
        ["Dead nodes", fmtCount(fs.NumDeadDataNodes) + " (Decommissioned: " + fmtCount(fs.NumDecomDeadDataNodes) + ", In Maintenance: " + fmtCount(fs.NumInMaintenanceDeadDataNodes) + ")"],
        ["Decommissioning", fmtCount(fs.NumDecommissioningDataNodes)],
        ["Entering maintenance", fmtCount(fs.NumEnteringMaintenanceDataNodes)],
        ["Total Datanode Volume Failures", fmtCount(fs.VolumeFailuresTotal) + " (" + fmtBytes(fs.EstimatedCapacityLostTotal) + " lost)"],
        ["Under-replicated blocks", fmtCount(fs.UnderReplicatedBlocks)],
        ["Pending deletion", fmtCount(fs.PendingDeletionBlocks)],
        ["Block deletion start", esc(fmtTime(fs.BlockDeletionStartTime))],
        ["Last checkpoint", esc(fmtTime(fsn.LastCheckpointTime))],
        ["Last HA transition", esc(fmtTime(st.LastHATransitionTime))],
        ["Last applied txid", esc(journal.LastAppliedOrWrittenTxId)],
        ["Replicated blocks", fmtCount(repl.TotalReplicatedBlocks)],
        ["Erasure coded block groups", fmtCount(ec.TotalECBlockGroups)],
        ["Enabled EC policies", esc(ec.EnabledEcPolicies || "")]
      ]);
      $("journal-txid").textContent = "Current transaction ID: " + (journal.LastAppliedOrWrittenTxId || "0");
      $("journal-table").innerHTML = journals.map(function (row) {
        return "<tr><td>" + esc(row.manager) + "</td><td>" + esc(row.stream) + "</td></tr>";
      }).join("") || "<tr><td colspan='2'>No journal streams reported.</td></tr>";
      var dirRows = [];
      ["active", "failed"].forEach(function (kind) {
        var map = dirs[kind] || {};
        Object.keys(map).forEach(function (path) {
          dirRows.push("<tr><td class='mono'>" + esc(path) + "</td><td>" + esc(map[path]) + "</td><td>" + kind + "</td></tr>");
        });
      });
      $("storage-table").innerHTML = dirRows.join("") || "<tr><td colspan='3'>No storage directories reported.</td></tr>";
      var types = blocks.StorageTypeStats || [];
      $("storage-types").innerHTML = types.map(function (row) {
        var v = row.value || {};
        return "<tr><td>" + esc(row.key) + "</td><td class='num'>" + fmtBytes(v.capacityTotal) + "</td><td class='num'>" + fmtBytes(v.capacityUsed) + "</td><td class='num'>" + fmtBytes(v.capacityRemaining) + "</td><td class='num'>" + fmtBytes(v.blockPoolUsed) + "</td><td class='num'>" + fmtCount(v.nodesInService) + "</td></tr>";
      }).join("") || "<tr><td colspan='6'>No storage types reported.</td></tr>";
      markUpdated();
    }).catch(function (err) { showErr(String(err)); });
  }

  /* ---------- datanodes ---------- */
  var nodeData = { live: {}, dead: {}, decom: {}, maint: {} };

  function nodeList(map, dead) {
    return Object.keys(map || {}).map(function (name) {
      var n = map[name] || {};
      var cap = num(n.capacity);
      var used = num(n.used != null ? n.used : n.usedSpace);
      var nondfs = num(n.nonDfsUsedSpace);
      return {
        dead: dead,
        state: n.adminState || (dead ? "Dead" : "In Service"),
        name: (n.location || "") + "/" + name + " (" + (n.xferaddr || "") + ")",
        http: n.infoAddr || "",
        contact: num(n.lastContact),
        report: num(n.lastBlockReport),
        used: used,
        nondfs: nondfs,
        remaining: n.remaining != null ? num(n.remaining) : Math.max(0, cap - used - nondfs),
        capacity: cap,
        blocks: num(n.numBlocks),
        bpused: num(n.blockPoolUsed),
        bppct: n.blockPoolUsedPercent != null ? num(n.blockPoolUsedPercent) : (cap ? used * 100 / cap : 0),
        version: n.version || ""
      };
    });
  }

  function nodeRowHtml(n) {
    var usedPct = n.capacity ? Math.min(100, Math.round((n.used + n.nondfs) * 100 / n.capacity)) : 0;
    var cls = usedPct >= 90 ? "bad" : (usedPct >= 75 ? "warn" : "");
    var stateBadge = "<span class='badge " + (n.dead ? "dead" : "active") + "'>" + esc(n.dead ? "Dead" : n.state) + "</span>";
    return "<tr>" +
      "<td>" + stateBadge + "</td>" +
      "<td class='mono'>" + esc(n.name) + "</td>" +
      "<td>" + (n.dead || !n.http ? esc(n.http) : "<a href='http://" + esc(n.http) + "/'>" + esc(n.http) + "</a>") + "</td>" +
      "<td class='num'>" + esc(n.contact) + " s" + (n.dead ? " ago" : "") + "</td>" +
      "<td class='num'>" + (n.dead ? "" : esc(n.report) + " min") + "</td>" +
      "<td class='num'>" + (n.dead ? "" : fmtBytes(n.used)) + "</td>" +
      "<td class='num'>" + (n.dead ? "" : fmtBytes(n.nondfs)) + "</td>" +
      "<td class='num'>" + (n.dead ? "" : fmtBytes(n.remaining)) + "</td>" +
      "<td class='num'>" + (n.dead ? "" : fmtBytes(n.capacity) + " (" + usedPct + "%)<div class='bar'><span class='" + cls + "' style='width:" + usedPct + "%'></span></div>") + "</td>" +
      "<td class='num'>" + (n.dead ? "" : fmtCount(n.blocks)) + "</td>" +
      "<td class='num'>" + (n.dead ? "" : fmtBytes(n.bpused) + " (" + fmtPct(n.bppct) + ")") + "</td>" +
      "<td>" + esc(n.version) + "</td>" +
      "</tr>";
  }

  function fillNodeTable(id, list, dead) {
    var table = $(id);
    if (!table) return;
    var state = nodeSort[id] || { key: "name", dir: 1 };
    var th = table.querySelector("th[data-sort='" + state.key + "']");
    var type = th && th.getAttribute("data-type") === "num" ? "num" : "str";
    var filtered = list.filter(function (n) {
      if (!dnFilter || id.indexOf("ov-") === 0) return true;
      var q = dnFilter.toLowerCase();
      return n.name.toLowerCase().indexOf(q) >= 0 || n.http.toLowerCase().indexOf(q) >= 0;
    });
    filtered.sort(function (a, b) { return compare(a[state.key], b[state.key], type, state.dir); });
    markSort(table, state);
    table.querySelector("tbody").innerHTML = filtered.map(nodeRowHtml).join("") ||
      "<tr><td colspan='12' class='muted'>" + (dead ? "No dead DataNodes." : "No live DataNodes.") + "</td></tr>";
  }

  function renderNodeTables() {
    var live = nodeList(nodeData.live, false);
    var dead = nodeList(nodeData.dead, true);
    fillNodeTable("ov-live-table", live, false);
    fillNodeTable("ov-dead-table", dead, true);
    fillNodeTable("live-table", live, false);
    fillNodeTable("dead-table", dead, true);
    [["ov-live-count", live.length], ["ov-dead-count", dead.length], ["live-count", live.length], ["dead-count", dead.length]].forEach(function (p) {
      if ($(p[0])) $(p[0]).textContent = fmtCount(p[1]);
    });
  }

  function renderDatanodes() {
    return bean("Hadoop:service=NameNode,name=NameNodeInfo").then(function (nn) {
      clearErr();
      nodeData.live = parseJsonField(nn.LiveNodes);
      nodeData.dead = parseJsonField(nn.DeadNodes);
      var decom = parseJsonField(nn.DecomNodes);
      var maint = parseJsonField(nn.EnteringMaintenanceNodes);
      renderNodeTables();
      var decomKeys = Object.keys(decom);
      $("decom-note").textContent = decomKeys.length ? (decomKeys.length + " node(s) decommissioning.") : "No nodes are decommissioning.";
      $("decom-table").innerHTML = decomKeys.map(function (name) {
        var n = decom[name] || {};
        return "<tr><td class='mono'>" + esc((n.location || "") + "/" + name + " (" + (n.xferaddr || "") + ")") + "</td><td class='num'>" + fmtCount(n.underReplicatedBlocks) + "</td><td class='num'>" + fmtCount(n.decommissionOnlyReplicas) + "</td><td class='num'>" + fmtCount(n.underReplicateInOpenFiles) + "</td><td class='num'>" + fmtCount(n.decommissionDuration) + " ms</td></tr>";
      }).join("") || "<tr><td colspan='5' class='muted'>None.</td></tr>";
      var maintKeys = Object.keys(maint);
      $("maint-note").textContent = maintKeys.length ? (maintKeys.length + " node(s) entering maintenance.") : "No nodes are entering maintenance.";
      $("maint-table").innerHTML = maintKeys.map(function (name) {
        var n = maint[name] || {};
        return "<tr><td class='mono'>" + esc((n.location || "") + "/" + name + " (" + (n.xferaddr || "") + ")") + "</td><td class='num'>" + fmtCount(n.underReplicatedBlocks) + "</td><td class='num'>" + fmtCount(n.maintenanceOnlyReplicas) + "</td><td class='num'>" + fmtCount(n.underReplicateInOpenFiles) + "</td></tr>";
      }).join("") || "<tr><td colspan='4' class='muted'>None.</td></tr>";
      markUpdated();
    }).catch(function (err) { showErr(String(err)); });
  }

  function renderVolumeFailures() {
    return bean("Hadoop:service=NameNode,name=NameNodeInfo").then(function (nn) {
      var live = parseJsonField(nn.LiveNodes);
      var keys = Object.keys(live);
      var failed = keys.filter(function (name) { return num((live[name] || {}).volfails) > 0; });
      $("volume-note").textContent = failed.length ? (failed.length + " node(s) with volume failures.") : "There are no reported volume failures.";
      $("volume-table").innerHTML = (failed.length ? failed : keys).map(function (name) {
        var n = live[name] || {};
        var locs = n.failedStorageIDs || [];
        return "<tr><td class='mono'>" + esc((n.location || "") + "/" + name + " (" + (n.xferaddr || "") + ")") + "</td><td>" + esc(fmtTime(n.lastVolumeFailureDate)) + "</td><td class='num'>" + fmtCount(n.volfails) + "</td><td class='num'>" + fmtBytes(n.estimatedCapacityLostTotal) + "</td><td>" + esc(Array.isArray(locs) ? locs.join(", ") : "") + "</td></tr>";
      }).join("") || "<tr><td colspan='5'>There are no reported volume failures.</td></tr>";
    }).catch(function (err) { showErr(String(err)); });
  }

  function renderStartup() {
    return fetch("/startupProgress").then(function (r) { return r.json(); }).then(function (doc) {
      $("startup-summary").textContent = "Elapsed " + fmtCount(doc.elapsedTime) + " ms, " + Math.round(num(doc.percentComplete) * 100) + "% complete.";
      var html = "";
      (doc.phases || []).forEach(function (p) {
        html += "<tr><td>" + esc(p.desc || p.name) + "</td><td class='num'>" + Math.round(num(p.percentComplete) * 100) + "%</td><td class='num'>" + fmtCount(p.elapsedTime) + " ms</td></tr>";
        (p.steps || []).forEach(function (s) {
          html += "<tr><td class='muted'>" + esc(s.desc || s.name) + " (" + fmtCount(s.count) + "/" + fmtCount(s.total) + ")</td><td class='num'>" + Math.round(num(s.percentComplete) * 100) + "%</td><td></td></tr>";
        });
      });
      $("startup-table").innerHTML = html;
    }).catch(function (err) { showErr(String(err)); });
  }

  function renderSnapshots() {
    return bean("Hadoop:service=NameNode,name=SnapshotInfo").then(function (info) {
      var dirs = info.SnapshottableDirectories || [];
      var snaps = info.Snapshots || [];
      if (!Array.isArray(dirs)) dirs = [];
      if (!Array.isArray(snaps)) snaps = [];
      $("snap-summary").textContent = "Snapshottable directories: " + dirs.length + ". Snapshots: " + snaps.length + ".";
      $("snap-table").innerHTML = dirs.map(function (row) {
        return "<tr><td class='mono'>" + esc(row.path) + "</td><td class='num'>" + fmtCount(row.snapshotNumber) + "</td><td class='num'>" + fmtCount(row.snapshotQuota) + "</td><td>" + esc(fmtTime(row.modificationTime)) + "</td><td class='mono'>" + esc(row.permission) + "</td><td>" + esc(row.owner) + "</td><td>" + esc(row.group) + "</td></tr>";
      }).join("") || "<tr><td colspan='7'>None.</td></tr>";
    }).catch(function (err) { showErr(String(err)); });
  }

  /* ---------- explorer ---------- */
  function encodePath(path) {
    return path.split("/").map(encodeURIComponent).join("/");
  }

  function normalizePath(path) {
    path = String(path || "/").trim();
    if (path.charAt(0) !== "/") path = "/" + path;
    var parts = [];
    path.split("/").forEach(function (part) {
      if (!part || part === ".") return;
      if (part === "..") { parts.pop(); return; }
      parts.push(part);
    });
    return "/" + parts.join("/");
  }

  function joinPath(dir, name) {
    return (dir === "/" ? "" : dir) + "/" + name;
  }

  function parentPath(path) {
    var p = normalizePath(path);
    if (p === "/") return "/";
    var idx = p.lastIndexOf("/");
    return idx <= 0 ? "/" : p.slice(0, idx);
  }

  function renderCrumb(path) {
    var parts = path.split("/").filter(Boolean);
    var html = "<a href='#' data-path='/'>/</a>";
    var acc = "";
    parts.forEach(function (part, i) {
      acc += "/" + part;
      if (i > 0) html += "<span class='sep'>/</span>";
      html += i === parts.length - 1 ? "<span>" + esc(part) + "</span>" : "<a href='#' data-path='" + esc(acc) + "'>" + esc(part) + "</a>";
    });
    $("crumb").innerHTML = html;
    $("crumb").querySelectorAll("a[data-path]").forEach(function (a) {
      a.addEventListener("click", function (ev) { ev.preventDefault(); browse(a.getAttribute("data-path")); });
    });
    if ($("goto-path") && document.activeElement !== $("goto-path")) $("goto-path").value = path;
    $("go-up").disabled = path === "/";
  }

  function browse(path, keepHash) {
    path = normalizePath(path);
    browsePath = path;
    renderCrumb(path);
    if (!keepHash) {
      var want = "#" + path;
      if (location.hash !== want) history.replaceState(null, "", want);
    }
    fetch("/webhdfs/v1" + encodePath(path) + "?op=LISTSTATUS").then(function (r) {
      return r.json().then(function (doc) {
        if (!r.ok) {
          var ex = doc.RemoteException || {};
          throw new Error((ex.exception || "LISTSTATUS") + " " + r.status + (ex.message ? ": " + ex.message : ""));
        }
        return doc;
      });
    }).then(function (doc) {
      clearErr();
      browseList = (((doc.FileStatuses || {}).FileStatus) || []);
      renderBrowseRows();
    }).catch(function (err) {
      browseList = [];
      renderBrowseRows();
      showErr("Cannot list " + path + ": " + err.message);
    });
    fetch("/webhdfs/v1" + encodePath(path) + "?op=GETCONTENTSUMMARY").then(function (r) { return r.json(); }).then(function (doc) {
      var s = doc.ContentSummary || {};
      $("browse-summary").innerHTML = rows([
        ["Directories", fmtCount(s.directoryCount)],
        ["Files", fmtCount(s.fileCount)],
        ["Length", fmtBytes(s.length)],
        ["Space consumed", fmtBytes(s.spaceConsumed)],
        ["Quota", (s.quota == null || num(s.quota) < 0 || num(s.quota) >= 9223372036854775000) ? "none" : fmtCount(s.quota) + " files"],
        ["Space quota", (s.spaceQuota == null || num(s.spaceQuota) < 0 || num(s.spaceQuota) >= 9223372036854775000) ? "none" : fmtBytes(s.spaceQuota)]
      ]);
    }).catch(function () {});
  }

  function renderBrowseRows() {
    var table = $("browse-table-el");
    var filter = ($("browse-filter") && $("browse-filter").value || "").toLowerCase();
    var th = table.querySelector("th[data-sort='" + browseSort.key + "']");
    var type = th && th.getAttribute("data-type") === "num" ? "num" : "str";
    var list = browseList.map(function (f) {
      return {
        raw: f,
        type: f.type || "",
        name: f.pathSuffix || "",
        perm: f.permission || "",
        owner: f.owner || "",
        group: f.group || "",
        size: num(f.length),
        repl: num(f.replication),
        block: num(f.blockSize),
        mtime: num(f.modificationTime)
      };
    }).filter(function (f) { return !filter || f.name.toLowerCase().indexOf(filter) >= 0; });
    list.sort(function (a, b) {
      var ad = a.type === "DIRECTORY" ? 0 : 1, bd = b.type === "DIRECTORY" ? 0 : 1;
      if (ad !== bd) return ad - bd;
      return compare(a[browseSort.key], b[browseSort.key], type, browseSort.dir);
    });
    markSort(table, browseSort);
    $("browse-table").innerHTML = list.map(function (f) {
      var child = joinPath(browsePath, f.name);
      var isDir = f.type === "DIRECTORY";
      var icon = isDir ? "<span class='icon dir' aria-hidden='true'>&#128193;</span>" : "<span class='icon file' aria-hidden='true'>&#128196;</span>";
      var name = isDir
        ? "<a href='#" + esc(child) + "' data-path='" + esc(child) + "'>" + esc(f.name) + "</a>"
        : "<a href='#' data-file='" + esc(child) + "'>" + esc(f.name) + "</a>";
      return "<tr>" +
        "<td>" + esc(isDir ? "Directory" : (f.type === "FILE" ? "File" : f.type)) + "</td>" +
        "<td>" + icon + name + "</td>" +
        "<td class='mono'>" + esc(f.perm) + "</td>" +
        "<td>" + esc(f.owner) + "</td>" +
        "<td>" + esc(f.group) + "</td>" +
        "<td class='num'>" + (isDir ? "" : fmtBytes(f.size)) + "</td>" +
        "<td class='num'>" + (isDir ? "" : esc(f.repl)) + "</td>" +
        "<td class='num'>" + (isDir ? "" : fmtBytes(f.block)) + "</td>" +
        "<td class='num'>" + esc(fmtTime(f.mtime)) + "</td>" +
        "</tr>";
    }).join("") || "<tr><td colspan='9' class='muted'>" + (filter ? "No entries match the filter." : "Empty directory.") + "</td></tr>";
    $("browse-count").textContent = list.length + " of " + browseList.length + " entries";
    $("browse-table").querySelectorAll("a[data-path]").forEach(function (a) {
      a.addEventListener("click", function (ev) { ev.preventDefault(); browse(a.getAttribute("data-path")); });
    });
    $("browse-table").querySelectorAll("a[data-file]").forEach(function (a) {
      a.addEventListener("click", function (ev) { ev.preventDefault(); showFile(a.getAttribute("data-file")); });
    });
  }

  function openDrawer() {
    $("drawer").hidden = false;
    $("drawer-backdrop").hidden = false;
    $("drawer-close").focus();
  }

  function closeDrawer() {
    $("drawer").hidden = true;
    $("drawer-backdrop").hidden = true;
  }

  function showFile(path) {
    $("drawer-title").textContent = path;
    $("file-info-table").innerHTML = "<tr><td class='muted'>Loading…</td></tr>";
    $("file-blocks").innerHTML = "";
    $("file-download").href = "/webhdfs/v1" + encodePath(path) + "?op=OPEN";
    openDrawer();
    Promise.all([
      fetch("/webhdfs/v1" + encodePath(path) + "?op=GETFILESTATUS").then(function (r) { return r.json(); }),
      fetch("/webhdfs/v1" + encodePath(path) + "?op=GET_BLOCK_LOCATIONS").then(function (r) { return r.ok ? r.json() : {}; })
    ]).then(function (parts) {
      var f = (parts[0].FileStatus) || {};
      var blocks = (((parts[1].LocatedBlocks || {}).locatedBlocks) || []);
      $("file-info-table").innerHTML = rows([
        ["Path", "<span class='mono'>" + esc(path) + "</span>"],
        ["Type", esc(f.type)],
        ["Length", fmtBytes(f.length) + " <span class='muted'>(" + fmtCount(f.length) + " B)</span>"],
        ["Replication", esc(f.replication)],
        ["Block size", fmtBytes(f.blockSize)],
        ["Owner", esc(f.owner)],
        ["Group", esc(f.group)],
        ["Permission", "<span class='mono'>" + esc(f.permission) + "</span>"],
        ["Modified", esc(fmtTime(f.modificationTime))],
        ["Accessed", esc(fmtTime(f.accessTime))],
        ["Blocks", fmtCount(blocks.length)]
      ]);
      $("file-blocks").innerHTML = blocks.map(function (b) {
        var locs = (b.locations || []).map(function (loc) { return esc(loc.hostName || loc.ipAddr || ""); }).join(", ");
        return "<tr><td class='mono'>" + esc((b.block || {}).blockId) + "</td><td class='num'>" + fmtBytes(b.offset) + "</td><td class='num'>" + fmtBytes((b.block || {}).numBytes) + "</td><td>" + (locs || "<span class='muted'>none</span>") + "</td></tr>";
      }).join("") || "<tr><td colspan='4' class='muted'>No blocks.</td></tr>";
    }).catch(function (err) { showErr(String(err)); });
  }

  function bindExplorer() {
    $("goto-form").addEventListener("submit", function (ev) {
      ev.preventDefault();
      browse($("goto-path").value);
    });
    $("go-up").addEventListener("click", function () { browse(parentPath(browsePath)); });
    $("browse-filter").addEventListener("input", renderBrowseRows);
    $("drawer-close").addEventListener("click", closeDrawer);
    $("drawer-backdrop").addEventListener("click", closeDrawer);
    document.addEventListener("keydown", function (ev) { if (ev.key === "Escape") closeDrawer(); });
    window.addEventListener("hashchange", function () {
      var h = location.hash.slice(1);
      if (h.charAt(0) === "/") browse(decodeURIComponent(h), true);
    });
  }

  /* ---------- tabs and refresh ---------- */
  function setActiveNav() {
    var hash = page === "browse" ? "" : currentTab;
    document.querySelectorAll("nav a.item").forEach(function (a) {
      var href = a.getAttribute("href") || "";
      var active = page === "browse" ? href === "/explorer.html" : href === hash;
      a.classList.toggle("active", active);
    });
  }

  function refreshCurrent() {
    if (currentTab === "#overview") return renderOverview();
    if (currentTab === "#datanodes") return renderDatanodes();
    if (currentTab === "#volumefailures") return renderVolumeFailures();
    if (currentTab === "#startup") return renderStartup();
    if (currentTab === "#snapshots") return renderSnapshots();
    return null;
  }

  function schedule() {
    if (timer) { clearInterval(timer); timer = null; }
    if (liveRefresh) timer = setInterval(refreshCurrent, REFRESH_MS);
  }

  function showTab() {
    var hash = location.hash || "#overview";
    if (!$(hash.slice(1)) || !$(hash.slice(1)).classList.contains("tab")) hash = "#overview";
    currentTab = hash;
    document.querySelectorAll(".tab").forEach(function (el) { el.hidden = true; });
    $(hash.slice(1)).hidden = false;
    setActiveNav();
    refreshCurrent();
  }

  function bindRefresh() {
    ["live-refresh", "live-refresh-dn"].forEach(function (id) {
      var box = $(id);
      if (!box) return;
      try {
        var saved = localStorage.getItem("hdfs-rs-live-refresh");
        if (saved === "off") { liveRefresh = false; }
      } catch (e) {}
      box.checked = liveRefresh;
      box.addEventListener("change", function () {
        liveRefresh = box.checked;
        ["live-refresh", "live-refresh-dn"].forEach(function (other) { if ($(other)) $(other).checked = liveRefresh; });
        try { localStorage.setItem("hdfs-rs-live-refresh", liveRefresh ? "on" : "off"); } catch (e) {}
        schedule();
      });
    });
    ["refresh-now", "refresh-now-dn"].forEach(function (id) {
      if ($(id)) $(id).addEventListener("click", refreshCurrent);
    });
    if ($("dn-filter")) $("dn-filter").addEventListener("input", function () { dnFilter = $("dn-filter").value; renderNodeTables(); });
  }

  bindTheme();
  bindSortable();
  if (page === "browse") {
    bindExplorer();
    setActiveNav();
    var initial = location.hash.slice(1);
    var query = new URLSearchParams(location.search).get("path");
    browse(initial.charAt(0) === "/" ? decodeURIComponent(initial) : (query || "/"));
  } else {
    bindRefresh();
    window.addEventListener("hashchange", showTab);
    showTab();
    schedule();
  }
})();
