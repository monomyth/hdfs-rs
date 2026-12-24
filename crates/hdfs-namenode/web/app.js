(function () {
  "use strict";

  var page = document.body.getAttribute("data-page") || "overview";

  function $(id) { return document.getElementById(id); }

  function fmtBytes(n) {
    n = Number(n) || 0;
    var u = ["B", "KB", "MB", "GB", "TB", "PB"];
    var i = 0;
    while (n >= 1024 && i < u.length - 1) { n /= 1024; i += 1; }
    return (i === 0 ? n : n.toFixed(2)) + " " + u[i];
  }

  function fmtTime(ms) {
    ms = Number(ms) || 0;
    if (!ms) return "Never";
    return new Date(ms).toISOString().replace("T", " ").replace(".000Z", " UTC");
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

  function parseJsonField(value) {
    if (value == null) return {};
    if (typeof value === "object") return value;
    try { return JSON.parse(value); } catch (e) { return {}; }
  }

  function setActiveNav() {
    var hash = location.hash || (page === "browse" ? "#browse" : "#overview");
    document.querySelectorAll("nav a.item").forEach(function (a) {
      a.classList.toggle("active", a.getAttribute("href") === hash || (page === "browse" && a.getAttribute("href") === "/explorer.html"));
    });
  }

  function renderOverview() {
    Promise.all([
      bean("Hadoop:service=NameNode,name=NameNodeInfo"),
      bean("Hadoop:service=NameNode,name=NameNodeStatus"),
      bean("Hadoop:service=NameNode,name=FSNamesystemState"),
      bean("Hadoop:service=NameNode,name=FSNamesystem"),
      bean("Hadoop:service=NameNode,name=ReplicatedBlocksState"),
      bean("Hadoop:service=NameNode,name=BlockStats"),
      bean("java.lang:type=Memory"),
      fetch("/conf").then(function (r) { return r.text(); })
    ]).then(function (parts) {
      var nn = parts[0], st = parts[1], fs = parts[2], fsn = parts[3], repl = parts[4], blocks = parts[5], mem = parts[6], conf = parts[7];
      var heap = mem.HeapMemoryUsage || {};
      $("title-state").innerHTML = "<span class='badge " + (st.State || "") + "'>" + (st.State || "") + "</span>";
      $("host").textContent = st.HostAndPort || "";
      $("cards").innerHTML = [
        ["Files and directories", fs.FilesTotal],
        ["Blocks", fs.BlocksTotal],
        ["Live DataNodes", fs.NumLiveDataNodes],
        ["Dead DataNodes", fs.NumDeadDataNodes],
        ["Capacity used", fmtBytes(fs.CapacityUsed)],
        ["Capacity remaining", fmtBytes(fs.CapacityRemaining)]
      ].map(function (row) {
        return "<div class='card'><div class='k'>" + row[0] + "</div><div class='v'>" + row[1] + "</div></div>";
      }).join("");
      var started = nn.NNStartedTimeInMillis;
      var journal = parseJsonField(nn.JournalTransactionInfo);
      var dirs = parseJsonField(nn.NameDirStatuses);
      var usage = parseJsonField(nn.NodeUsage).nodeUsage || {};
      $("overview-table").innerHTML = rows([
        ["Started", fmtTime(started)],
        ["Version", nn.Version],
        ["Compiled", nn.CompileInfo],
        ["Cluster ID", nn.ClusterId],
        ["Block Pool ID", nn.BlockPoolId],
        ["Security", st.SecurityEnabled ? "on" : "off"],
        ["Safemode", nn.Safemode || "Safemode is off."],
        ["Configured Capacity", fmtBytes(nn.Total)],
        ["DFS Used", fmtBytes(nn.Used) + " (" + Number(nn.PercentUsed || 0).toFixed(2) + "%)"],
        ["DFS Remaining", fmtBytes(nn.Free) + " (" + Number(nn.PercentRemaining || 0).toFixed(2) + "%)"],
        ["Block Pool Used", fmtBytes(nn.BlockPoolUsedSpace)],
        ["DataNode usage min/median/max/stdDev", [usage.min, usage.median, usage.max, usage.stdDev].join(" / ")],
        ["Live nodes", fs.NumLiveDataNodes],
        ["Dead nodes", fs.NumDeadDataNodes],
        ["Decommissioning", fs.NumDecommissioningDataNodes],
        ["Under-replicated blocks", fs.UnderReplicatedBlocks],
        ["Pending deletion", fs.PendingDeletionBlocks],
        ["Last checkpoint", fmtTime(fsn.LastCheckpointTime)],
        ["Last HA transition", fmtTime(st.LastHATransitionTime)],
        ["Last applied txid", journal.LastAppliedOrWrittenTxId],
        ["Heap used", fmtBytes(heap.used) + " of " + fmtBytes(heap.committed)],
        ["Replicated blocks", repl.TotalReplicatedBlocks]
      ]);
      var dirRows = [];
      ["active", "failed"].forEach(function (kind) {
        var map = dirs[kind] || {};
        Object.keys(map).forEach(function (path) {
          dirRows.push("<tr><td>" + path + "</td><td>" + map[path] + "</td><td>" + kind + "</td></tr>");
        });
      });
      $("storage-table").innerHTML = dirRows.join("") || "<tr><td colspan='3'>No storage directories reported.</td></tr>";
      var ns = "";
      var nnid = "";
      conf.replace(/<property><name>([^<]+)<\/name><value>([^<]*)<\/value>/g, function (_, k, v) {
        if (k === "dfs.nameservice.id" || k === "dfs.nameservices") ns = ns || v;
        if (k === "dfs.ha.namenode.id") nnid = v;
        return "";
      });
      $("ha-line").textContent = ns ? ("Namespace " + ns + (nnid ? " / " + nnid : "")) : "Non-HA or nameservice id is unset.";
      void blocks;
    }).catch(function (err) { showErr(String(err)); });
  }

  function rows(pairs) {
    return pairs.map(function (p) {
      return "<tr><th>" + p[0] + "</th><td>" + (p[1] == null ? "" : p[1]) + "</td></tr>";
    }).join("");
  }

  function nodeRows(map, dead) {
    var html = "";
    Object.keys(map || {}).forEach(function (name) {
      var n = map[name] || {};
      var usedPct = n.capacity ? Math.round(((n.used || 0) + (n.nonDfsUsedSpace || 0)) * 100 / n.capacity) : 0;
      html += "<tr>" +
        "<td>" + (n.adminState || (dead ? "Dead" : "In Service")) + "</td>" +
        "<td>" + (n.location || "") + "/" + name + " (" + (n.xferaddr || "") + ")</td>" +
        "<td>" + (dead ? "" : "<a href='" + (n.infoAddr ? ("http://" + String(n.infoAddr)) : "#") + "'>" + (n.infoAddr || "") + "</a>") + "</td>" +
        "<td>" + (n.lastContact == null ? "" : n.lastContact + (dead ? "s ago" : "s")) + "</td>" +
        "<td>" + (dead ? "" : fmtBytes(n.used)) + "</td>" +
        "<td>" + (dead ? "" : fmtBytes(n.capacity)) + "<div class='bar'><span style='width:" + usedPct + "%'></span></div></td>" +
        "<td>" + (dead ? "" : (n.numBlocks || 0)) + "</td>" +
        "<td>" + (n.version || "") + "</td>" +
        "</tr>";
    });
    return html || "<tr><td colspan='8'>None.</td></tr>";
  }

  function renderDatanodes() {
    bean("Hadoop:service=NameNode,name=NameNodeInfo").then(function (nn) {
      var live = parseJsonField(nn.LiveNodes);
      var dead = parseJsonField(nn.DeadNodes);
      var decom = parseJsonField(nn.DecomNodes);
      var maint = parseJsonField(nn.EnteringMaintenanceNodes);
      $("live-table").innerHTML = nodeRows(live, false);
      $("dead-table").innerHTML = nodeRows(dead, true);
      $("decom-table").innerHTML = nodeRows(decom, false);
      $("maint-note").textContent = Object.keys(maint).length ? (Object.keys(maint).length + " node(s) entering maintenance.") : "No nodes are entering maintenance.";
      $("decom-note").textContent = Object.keys(decom).length ? (Object.keys(decom).length + " node(s) decommissioning.") : "No nodes are decommissioning.";
    }).catch(function (err) { showErr(String(err)); });
  }

  function renderStartup() {
    fetch("/startupProgress").then(function (r) { return r.json(); }).then(function (doc) {
      $("startup-summary").textContent = "Elapsed " + (doc.elapsedTime || 0) + " ms, " + Math.round((doc.percentComplete || 0) * 100) + "% complete.";
      var html = "";
      (doc.phases || []).forEach(function (p) {
        html += "<tr><td>" + (p.desc || p.name) + "</td><td>" + Math.round((p.percentComplete || 0) * 100) + "%</td><td>" + (p.elapsedTime || 0) + " ms</td></tr>";
        (p.steps || []).forEach(function (s) {
          html += "<tr><td class='muted'>" + (s.desc || s.name) + " (" + (s.count || 0) + "/" + (s.total || 0) + ")</td><td>" + Math.round((s.percentComplete || 0) * 100) + "%</td><td></td></tr>";
        });
      });
      $("startup-table").innerHTML = html;
    }).catch(function (err) { showErr(String(err)); });
  }

  function renderSnapshots() {
    bean("Hadoop:service=NameNode,name=SnapshotInfo").then(function (info) {
      $("snap-summary").textContent = "Snapshottable directories: " + (info.SnapshottableDirectories || 0) + ". Snapshots: " + (info.Snapshots || 0) + ".";
    }).catch(function (err) { showErr(String(err)); });
  }

  function browse(path) {
    path = path || "/";
    $("crumb").textContent = path;
    fetch("/webhdfs/v1" + encodePath(path) + "?op=LISTSTATUS").then(function (r) {
      if (!r.ok) throw new Error("LISTSTATUS " + r.status);
      return r.json();
    }).then(function (doc) {
      var list = (((doc.FileStatuses || {}).FileStatus) || []);
      $("browse-table").innerHTML = list.map(function (f) {
        var child = (path === "/" ? "" : path) + "/" + f.pathSuffix;
        var name = f.type === "DIRECTORY"
          ? "<a href='#browse' data-path='" + child + "'>" + f.pathSuffix + "</a>"
          : "<a href='/webhdfs/v1" + encodePath(child) + "?op=OPEN'>" + f.pathSuffix + "</a>";
        return "<tr><td>" + f.type + "</td><td>" + name + "</td><td>" + fmtBytes(f.length) + "</td><td>" + f.owner + ":" + f.group + "</td><td>" + f.permission + "</td><td>" + fmtTime(f.modificationTime) + "</td></tr>";
      }).join("") || "<tr><td colspan='6'>Empty directory.</td></tr>";
      document.querySelectorAll("#browse-table a[data-path]").forEach(function (a) {
        a.addEventListener("click", function (ev) {
          ev.preventDefault();
          browse(a.getAttribute("data-path"));
        });
      });
    }).catch(function (err) { showErr(String(err)); });
  }

  function encodePath(path) {
    return path.split("/").map(encodeURIComponent).join("/");
  }

  function showTab() {
    var hash = location.hash || "#overview";
    document.querySelectorAll(".tab").forEach(function (el) { el.hidden = true; });
    var tab = $(hash.slice(1));
    if (tab) tab.hidden = false;
    setActiveNav();
    if (hash === "#overview") renderOverview();
    if (hash === "#datanodes") renderDatanodes();
    if (hash === "#startup") renderStartup();
    if (hash === "#snapshots") renderSnapshots();
    if (hash === "#browse") browse("/");
  }

  window.addEventListener("hashchange", showTab);
  if (page === "browse") {
    location.hash = "#browse";
  }
  showTab();
})();
