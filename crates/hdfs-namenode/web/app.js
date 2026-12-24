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
      var href = a.getAttribute("href") || "";
      a.classList.toggle("active", href === hash || href.endsWith(hash) || (page === "browse" && href === "/explorer.html"));
    });
  }

  function rows(pairs) {
    return pairs.map(function (p) {
      return "<tr><th>" + p[0] + "</th><td>" + (p[1] == null ? "" : p[1]) + "</td></tr>";
    }).join("");
  }

  function renderOverview() {
    Promise.all([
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
      var nn = parts[0], st = parts[1], fs = parts[2], fsn = parts[3], repl = parts[4], ec = parts[5], blocks = parts[6], mem = parts[7], conf = parts[8];
      var heap = mem.HeapMemoryUsage || {};
      var nonheap = mem.NonHeapMemoryUsage || {};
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
      var journals = parseJsonField(nn.NameJournalStatus);
      if (!Array.isArray(journals)) journals = [];
      $("overview-table").innerHTML = rows([
        ["Started", fmtTime(started)],
        ["Version", nn.Version],
        ["Compiled", nn.CompileInfo],
        ["Cluster ID", nn.ClusterId],
        ["Block Pool ID", nn.BlockPoolId],
        ["Security", st.SecurityEnabled ? "on" : "off"],
        ["Safemode", nn.Safemode || "Safemode is off."],
        ["Heap Memory", fmtBytes(heap.used) + " used of " + fmtBytes(heap.committed) + ". Max " + (heap.max < 0 ? "unbounded" : fmtBytes(heap.max))],
        ["Non Heap Memory", fmtBytes(nonheap.used) + " used of " + fmtBytes(nonheap.committed)],
        ["Configured Capacity", fmtBytes(nn.Total)],
        ["Configured Remote Capacity", fmtBytes(nn.ProvidedCapacity)],
        ["DFS Used", fmtBytes(nn.Used) + " (" + Number(nn.PercentUsed || 0).toFixed(2) + "%)"],
        ["Non DFS Used", fmtBytes(nn.NonDfsUsedSpace)],
        ["DFS Remaining", fmtBytes(nn.Free) + " (" + Number(nn.PercentRemaining || 0).toFixed(2) + "%)"],
        ["Block Pool Used", fmtBytes(nn.BlockPoolUsedSpace) + " (" + Number(nn.PercentBlockPoolUsed || 0).toFixed(2) + "%)"],
        ["DataNode usage min/median/max/stdDev", [usage.min, usage.median, usage.max, usage.stdDev].join(" / ")],
        ["Live nodes", fs.NumLiveDataNodes + " (Decommissioned: " + (fs.NumDecomLiveDataNodes || 0) + ", In Maintenance: " + (fs.NumInMaintenanceLiveDataNodes || 0) + ")"],
        ["Dead nodes", fs.NumDeadDataNodes + " (Decommissioned: " + (fs.NumDecomDeadDataNodes || 0) + ", In Maintenance: " + (fs.NumInMaintenanceDeadDataNodes || 0) + ")"],
        ["Decommissioning", fs.NumDecommissioningDataNodes],
        ["Entering maintenance", fs.NumEnteringMaintenanceDataNodes],
        ["Total Datanode Volume Failures", (fs.VolumeFailuresTotal || 0) + " (" + fmtBytes(fs.EstimatedCapacityLostTotal) + ")"],
        ["Under-replicated blocks", fs.UnderReplicatedBlocks],
        ["Pending deletion", fs.PendingDeletionBlocks],
        ["Block deletion start", fmtTime(fs.BlockDeletionStartTime)],
        ["Last checkpoint", fmtTime(fsn.LastCheckpointTime)],
        ["Last HA transition", fmtTime(st.LastHATransitionTime)],
        ["Last applied txid", journal.LastAppliedOrWrittenTxId],
        ["Replicated blocks", repl.TotalReplicatedBlocks],
        ["Erasure coded block groups", ec.TotalECBlockGroups],
        ["Enabled EC policies", ec.EnabledEcPolicies || ""]
      ]);
      $("journal-txid").textContent = "Current transaction ID: " + (journal.LastAppliedOrWrittenTxId || "0");
      $("journal-table").innerHTML = journals.map(function (row) {
        return "<tr><td>" + (row.manager || "") + "</td><td>" + (row.stream || "") + "</td></tr>";
      }).join("") || "<tr><td colspan='2'>No journal streams reported.</td></tr>";
      var dirRows = [];
      ["active", "failed"].forEach(function (kind) {
        var map = dirs[kind] || {};
        Object.keys(map).forEach(function (path) {
          dirRows.push("<tr><td>" + path + "</td><td>" + map[path] + "</td><td>" + kind + "</td></tr>");
        });
      });
      $("storage-table").innerHTML = dirRows.join("") || "<tr><td colspan='3'>No storage directories reported.</td></tr>";
      var types = blocks.StorageTypeStats || [];
      $("storage-types").innerHTML = types.map(function (row) {
        var v = row.value || {};
        return "<tr><td>" + (row.key || "") + "</td><td>" + fmtBytes(v.capacityTotal) + "</td><td>" + fmtBytes(v.capacityUsed) + "</td><td>" + fmtBytes(v.capacityRemaining) + "</td><td>" + fmtBytes(v.blockPoolUsed) + "</td><td>" + (v.nodesInService || 0) + "</td></tr>";
      }).join("") || "<tr><td colspan='6'>No storage types reported.</td></tr>";
      var ns = "";
      var nnid = "";
      conf.replace(/<property><name>([^<]+)<\/name><value>([^<]*)<\/value>/g, function (_, k, v) {
        if (k === "dfs.nameservice.id" || k === "dfs.nameservices") ns = ns || v;
        if (k === "dfs.ha.namenode.id") nnid = v;
        return "";
      });
      $("ha-line").textContent = (ns && nnid) ? ("Namespace: " + ns + "  Namenode ID: " + nnid) : "Non-HA or nameservice id is unset.";
    }).catch(function (err) { showErr(String(err)); });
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
        "<td>" + (dead ? "" : ((n.lastBlockReport || 0) + "m")) + "</td>" +
        "<td>" + (dead ? "" : fmtBytes(n.used)) + "</td>" +
        "<td>" + (dead ? "" : fmtBytes(n.nonDfsUsedSpace)) + "</td>" +
        "<td>" + (dead ? "" : fmtBytes(n.capacity)) + "<div class='bar'><span style='width:" + usedPct + "%'></span></div></td>" +
        "<td>" + (dead ? "" : (n.numBlocks || 0)) + "</td>" +
        "<td>" + (dead ? "" : (fmtBytes(n.blockPoolUsed) + " (" + (n.blockPoolUsedPercent || 0) + "%)")) + "</td>" +
        "<td>" + (n.version || "") + "</td>" +
        "</tr>";
    });
    return html || "<tr><td colspan='11'>None.</td></tr>";
  }

  function renderDatanodes() {
    bean("Hadoop:service=NameNode,name=NameNodeInfo").then(function (nn) {
      var live = parseJsonField(nn.LiveNodes);
      var dead = parseJsonField(nn.DeadNodes);
      var decom = parseJsonField(nn.DecomNodes);
      var maint = parseJsonField(nn.EnteringMaintenanceNodes);
      $("live-table").innerHTML = nodeRows(live, false);
      $("dead-table").innerHTML = nodeRows(dead, true);
      var decomKeys = Object.keys(decom);
      $("decom-note").textContent = decomKeys.length ? (decomKeys.length + " node(s) decommissioning.") : "No nodes are decommissioning.";
      $("decom-table").innerHTML = decomKeys.map(function (name) {
        var n = decom[name] || {};
        return "<tr><td>" + (n.location || "") + "/" + name + " (" + (n.xferaddr || "") + ")</td><td>" + (n.underReplicatedBlocks || 0) + "</td><td>" + (n.decommissionOnlyReplicas || 0) + "</td><td>" + (n.underReplicateInOpenFiles || 0) + "</td><td>" + (n.decommissionDuration || 0) + "ms</td></tr>";
      }).join("") || "<tr><td colspan='5'>None.</td></tr>";
      var maintKeys = Object.keys(maint);
      $("maint-note").textContent = maintKeys.length ? (maintKeys.length + " node(s) entering maintenance.") : "No nodes are entering maintenance.";
      $("maint-table").innerHTML = maintKeys.map(function (name) {
        var n = maint[name] || {};
        return "<tr><td>" + (n.location || "") + "/" + name + " (" + (n.xferaddr || "") + ")</td><td>" + (n.underReplicatedBlocks || 0) + "</td><td>" + (n.maintenanceOnlyReplicas || 0) + "</td><td>" + (n.underReplicateInOpenFiles || 0) + "</td></tr>";
      }).join("") || "<tr><td colspan='4'>None.</td></tr>";
    }).catch(function (err) { showErr(String(err)); });
  }

  function renderVolumeFailures() {
    bean("Hadoop:service=NameNode,name=NameNodeInfo").then(function (nn) {
      var live = parseJsonField(nn.LiveNodes);
      var keys = Object.keys(live);
      var failed = keys.filter(function (name) { return Number((live[name] || {}).volfails || 0) > 0; });
      $("volume-note").textContent = failed.length ? (failed.length + " node(s) with volume failures.") : "There are no reported volume failures.";
      $("volume-table").innerHTML = (failed.length ? failed : keys).map(function (name) {
        var n = live[name] || {};
        var locs = n.failedStorageIDs || [];
        return "<tr><td>" + (n.location || "") + "/" + name + " (" + (n.xferaddr || "") + ")</td><td>" + fmtTime(n.lastVolumeFailureDate) + "</td><td>" + (n.volfails || 0) + "</td><td>" + fmtBytes(n.estimatedCapacityLostTotal) + "</td><td>" + (Array.isArray(locs) ? locs.join(", ") : "") + "</td></tr>";
      }).join("") || "<tr><td colspan='5'>There are no reported volume failures.</td></tr>";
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
      var dirs = info.SnapshottableDirectories || [];
      var snaps = info.Snapshots || [];
      if (!Array.isArray(dirs)) dirs = [];
      if (!Array.isArray(snaps)) snaps = [];
      $("snap-summary").textContent = "Snapshottable directories: " + dirs.length + ". Snapshots: " + snaps.length + ".";
      $("snap-table").innerHTML = dirs.map(function (row) {
        return "<tr><td>" + (row.path || "") + "</td><td>" + (row.snapshotNumber || 0) + "</td><td>" + (row.snapshotQuota || 0) + "</td><td>" + fmtTime(row.modificationTime) + "</td><td>" + (row.permission || "") + "</td><td>" + (row.owner || "") + "</td><td>" + (row.group || "") + "</td></tr>";
      }).join("") || "<tr><td colspan='7'>None.</td></tr>";
    }).catch(function (err) { showErr(String(err)); });
  }

  function browse(path) {
    path = path || "/";
    $("crumb").textContent = path;
    $("file-info").hidden = true;
    fetch("/webhdfs/v1" + encodePath(path) + "?op=LISTSTATUS").then(function (r) {
      if (!r.ok) throw new Error("LISTSTATUS " + r.status);
      return r.json();
    }).then(function (doc) {
      var list = (((doc.FileStatuses || {}).FileStatus) || []);
      $("browse-table").innerHTML = list.map(function (f) {
        var child = (path === "/" ? "" : path) + "/" + f.pathSuffix;
        var name = f.type === "DIRECTORY"
          ? "<a href='#browse' data-path='" + child + "'>" + f.pathSuffix + "</a>"
          : "<a href='#browse' data-file='" + child + "'>" + f.pathSuffix + "</a>";
        return "<tr><td>" + f.type + "</td><td>" + name + "</td><td>" + fmtBytes(f.length) + "</td><td>" + (f.replication || 0) + "</td><td>" + fmtBytes(f.blockSize) + "</td><td>" + f.owner + ":" + f.group + "</td><td>" + f.permission + "</td><td>" + fmtTime(f.modificationTime) + "</td></tr>";
      }).join("") || "<tr><td colspan='8'>Empty directory.</td></tr>";
      document.querySelectorAll("#browse-table a[data-path]").forEach(function (a) {
        a.addEventListener("click", function (ev) {
          ev.preventDefault();
          browse(a.getAttribute("data-path"));
        });
      });
      document.querySelectorAll("#browse-table a[data-file]").forEach(function (a) {
        a.addEventListener("click", function (ev) {
          ev.preventDefault();
          showFile(a.getAttribute("data-file"));
        });
      });
    }).catch(function (err) { showErr(String(err)); });
    fetch("/webhdfs/v1" + encodePath(path) + "?op=GETCONTENTSUMMARY").then(function (r) { return r.json(); }).then(function (doc) {
      var s = doc.ContentSummary || {};
      $("browse-summary").innerHTML = rows([
        ["Directories", s.directoryCount],
        ["Files", s.fileCount],
        ["Length", fmtBytes(s.length)],
        ["Space consumed", fmtBytes(s.spaceConsumed)]
      ]);
    }).catch(function () {});
  }

  function showFile(path) {
    Promise.all([
      fetch("/webhdfs/v1" + encodePath(path) + "?op=GETFILESTATUS").then(function (r) { return r.json(); }),
      fetch("/webhdfs/v1" + encodePath(path) + "?op=GET_BLOCK_LOCATIONS").then(function (r) { return r.ok ? r.json() : {}; })
    ]).then(function (parts) {
      var f = (parts[0].FileStatus) || {};
      var blocks = (((parts[1].LocatedBlocks || {}).locatedBlocks) || []);
      $("file-info").hidden = false;
      $("file-download").href = "/webhdfs/v1" + encodePath(path) + "?op=OPEN";
      $("file-info-table").innerHTML = rows([
        ["Path", path],
        ["Length", fmtBytes(f.length)],
        ["Replication", f.replication],
        ["Block size", fmtBytes(f.blockSize)],
        ["Owner", (f.owner || "") + ":" + (f.group || "")],
        ["Permission", f.permission],
        ["Modified", fmtTime(f.modificationTime)]
      ]);
      $("file-blocks").innerHTML = blocks.map(function (b) {
        var locs = (b.locations || []).map(function (loc) { return loc.hostName || loc.ipAddr || ""; }).join(", ");
        return "<tr><td>" + ((b.block || {}).blockId || "") + "</td><td>" + (b.offset || 0) + "</td><td>" + ((b.block || {}).numBytes || 0) + "</td><td>" + locs + "</td></tr>";
      }).join("") || "<tr><td colspan='4'>No blocks.</td></tr>";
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
    if (hash === "#volumefailures") renderVolumeFailures();
    if (hash === "#startup") renderStartup();
    if (hash === "#snapshots") renderSnapshots();
    if (hash === "#browse") browse("/");
  }

  window.addEventListener("hashchange", showTab);
  if (page === "browse") {
    browse("/");
    setActiveNav();
  } else {
    showTab();
  }
})();
