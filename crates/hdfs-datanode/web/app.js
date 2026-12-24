(function () {
  "use strict";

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
      return "<tr><th>" + p[0] + "</th><td>" + (p[1] == null ? "" : p[1]) + "</td></tr>";
    }).join("");
  }

  function bean(name) {
    return fetch("/jmx?qry=" + encodeURIComponent(name)).then(function (r) {
      if (!r.ok) throw new Error("/jmx " + r.status);
      return r.json();
    }).then(function (doc) { return (doc.beans && doc.beans[0]) || {}; });
  }

  function setActiveNav() {
    var hash = location.hash || "#overview";
    document.querySelectorAll("nav a.item").forEach(function (a) {
      var href = a.getAttribute("href") || "";
      a.classList.toggle("active", href === hash);
    });
  }

  function render() {
    bean("Hadoop:service=DataNode,name=DataNodeInfo").then(function (dn) {
      var host = dn.DatanodeHostname || "";
      var port = dn.DataPort || "";
      $("host-port").textContent = host + (port ? ":" + port : "");
      $("version-line").textContent = dn.Version || "";
      $("cards").innerHTML = [
        ["Cluster ID", dn.ClusterId || ""],
        ["Xceivers", dn.XceiverCount],
        ["Transfer threads", dn.ActiveTransferThreadCount],
        ["Started", fmtTime(dn.DNStartedTimeInMillis)]
      ].map(function (row) {
        return "<div class='card'><div class='k'>" + row[0] + "</div><div class='v'>" + row[1] + "</div></div>";
      }).join("");
      $("overview-table").innerHTML = rows([
        ["Cluster ID", dn.ClusterId],
        ["Started", fmtTime(dn.DNStartedTimeInMillis)],
        ["Version", dn.Version],
        ["Software Version", dn.SoftwareVersion],
        ["Hostname", dn.DatanodeHostname],
        ["Data Port", dn.DataPort],
        ["HTTP Port", dn.HttpPort],
        ["RPC Port", dn.RpcPort],
        ["Security Enabled", String(dn.SecurityEnabled)],
        ["Xceiver Count", dn.XceiverCount],
        ["Active Transfer Threads", dn.ActiveTransferThreadCount],
        ["Xmits In Progress", dn.XmitsInProgress]
      ]);

      var actors = parseJsonField(dn.BPServiceActorInfo) || [];
      $("pool-table").innerHTML = actors.map(function (row) {
        var ha = String(row.NamenodeHaState || "").toLowerCase();
        var actor = String(row.ActorState || "").toLowerCase();
        return "<tr>" +
          "<td>" + (row.NamenodeAddress || "") + "</td>" +
          "<td><span class='badge " + ha + "'>" + (row.NamenodeHaState || "") + "</span></td>" +
          "<td>" + (row.BlockPoolID || "") + "</td>" +
          "<td><span class='badge " + actor + "'>" + (row.ActorState || "") + "</span></td>" +
          "<td>" + (row.LastHeartbeat || "0") + "s</td>" +
          "<td>" + (row.LastHeartbeatResponseTime || "0") + "s</td>" +
          "<td>" + (row.LastBlockReport || "0") + "s ago</td>" +
          "<td>" + fmtBytes(row.maxBlockReportSize) + " (" + fmtBytes(row.maxDataLength) + ")</td>" +
          "</tr>";
      }).join("") || "<tr><td colspan='8' class='muted'>No block pool actors yet.</td></tr>";

      var volumes = parseJsonField(dn.VolumeInfo) || {};
      var names = Object.keys(volumes);
      $("volume-table").innerHTML = names.map(function (name) {
        var v = volumes[name] || {};
        return "<tr>" +
          "<td>" + name + "</td>" +
          "<td>" + (v.storageType || "DISK") + "</td>" +
          "<td>" + fmtBytes(v.usedSpace) + "</td>" +
          "<td>" + fmtBytes(v.freeSpace) + "</td>" +
          "<td>" + fmtBytes(v.reservedSpace) + "</td>" +
          "<td>" + fmtBytes(v.reservedSpaceForReplicas) + "</td>" +
          "<td>" + (v.numBlocks == null ? "" : v.numBlocks) + "</td>" +
          "</tr>";
      }).join("") || "<tr><td colspan='7' class='muted'>No volumes reported.</td></tr>";
    }).catch(function (err) {
      showErr("Failed to load datanode information: " + err.message);
    });
  }

  setActiveNav();
  window.addEventListener("hashchange", setActiveNav);
  render();
  setInterval(render, 5000);
})();
