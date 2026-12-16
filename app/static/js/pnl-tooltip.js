/**
 * Compact card for the cumulative P&L chart.
 *
 * Date / amount / running-total rules live in app/chart_tooltip.py.
 * One row is the action and the cash. Rolls and spreads are already
 * collapsed before this clip. VISIBLE matches TIP_VISIBLE_MAX (5).
 * "+N more" expands the rest on hover or click — it is not a dead label.
 */
(function (global) {
  function token(name) {
    try {
      return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
    } catch (e) {
      return "";
    }
  }
  function markerColors() {
    return {
      buy: "#1d4ed8",
      sell: token("--loss"),
      lifecycle: "#6d28d9",
      income: token("--gain")
    };
  }
  var MONTHS = [
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December"
  ];
  var VISIBLE = 5;
  var MINUS = "\u2212";

  function wholeDollars(n) {
    var v = Number(n);
    if (!isFinite(v)) return null;
    var sign = v < 0 ? -1 : 1;
    var abs = Math.abs(v);
    var whole = Math.floor(abs);
    var frac = abs - whole;
    if (frac > 0.5 || Math.abs(frac - 0.5) < 1e-9) whole += 1;
    return sign * whole;
  }

  function formatDate(iso, today) {
    var parts = String(iso || "").slice(0, 10).split("-");
    if (parts.length < 3) return "";
    var y = +parts[0], m = +parts[1], d = +parts[2];
    if (!y || !m || !d) return "";
    var label = MONTHS[m - 1] + " " + d;
    var year = today || new Date().getFullYear();
    if (y !== year) label += ", " + y;
    return label;
  }

  function formatRunningNumber(n) {
    var w = wholeDollars(n);
    if (w === null) return null;
    var body = "$" + Math.abs(w).toLocaleString("en-US");
    if (w < 0) body = MINUS + body;
    return body;
  }

  function formatChange(n) {
    var w = wholeDollars(n);
    if (w === null) return null;
    if (w === 0) return "$0";
    var body = "$" + Math.abs(w).toLocaleString("en-US");
    return (w > 0 ? "+" : MINUS) + body;
  }

  function clip(tips, showAll) {
    var list = (tips || []).filter(Boolean);
    if (showAll || list.length <= VISIBLE) return { shown: list, more: 0 };
    return { shown: list.slice(0, VISIBLE), more: list.length - VISIBLE };
  }

  function markClass(el, name, on) {
    if (!el) return;
    if (el.classList) {
      el.classList.toggle(name, !!on);
      return;
    }
    var cls = String(el.className || "");
    var re = new RegExp("(^|\\s)" + name + "(\\s|$)");
    var has = re.test(cls);
    if (on && !has) el.className = (cls + " " + name).trim();
    if (!on && has) el.className = cls.replace(re, " ").replace(/\s+/g, " ").trim();
  }

  function markExpanded(el, on) {
    markClass(el, "is-expanded", on);
  }

  function appendNumbers(parent, text) {
    var re = /(\$[\d,]+(?:\.\d+)?|\d[\d,]*(?:\.\d+)?)/g;
    var last = 0;
    var match;
    var raw = String(text || "");
    while ((match = re.exec(raw))) {
      if (match.index > last) {
        parent.appendChild(document.createTextNode(raw.slice(last, match.index)));
      }
      var num = document.createElement("span");
      num.className = "ht-pnl-tip-num";
      num.textContent = match[0];
      parent.appendChild(num);
      last = match.index + match[0].length;
    }
    if (last < raw.length) parent.appendChild(document.createTextNode(raw.slice(last)));
  }

  function addLink(parent, href, text) {
    var link = document.createElement("a");
    link.className = "ht-pnl-tip-link";
    link.href = href || "#";
    link.textContent = text || "";
    parent.appendChild(link);
  }

  function fill(el, model) {
    el.replaceChildren();
    markExpanded(el, !!(model && model.expanded));
    markClass(el, "is-pinned", !!(model && model.pinned));
    var colors = markerColors();
    var date = document.createElement("div");
    date.className = "ht-pnl-tip-date";
    date.textContent = model.when || "";
    el.appendChild(date);

    var events = document.createElement("div");
    events.className = "ht-pnl-tip-events" + (model.expanded ? " is-scroll" : "");
    var clipped = clip(model.tips, model.expanded);
    clipped.shown.forEach(function (tip) {
      var row = document.createElement("div");
      row.className = "ht-pnl-tip-row";
      var dot = document.createElement("span");
      dot.className = "ht-pnl-tip-dot";
      dot.style.background = colors[tip.kind] || colors[model.kind] || "#64748b";
      var label = document.createElement("span");
      label.className = "ht-pnl-tip-label";
      var text = tip.label || "";
      if (tip.acct) text += " · " + tip.acct;
      appendNumbers(label, text);
      row.appendChild(dot);
      row.appendChild(label);
      if (tip.amt) {
        var tail = document.createElement("span");
        tail.className = "ht-pnl-tip-tail";
        var sep = document.createElement("span");
        sep.className = "ht-pnl-tip-sep";
        sep.textContent = "\u00b7";
        var amt = document.createElement("span");
        amt.className = "ht-pnl-tip-amt " + (tip.sign < 0 ? "neg" : "pos");
        amt.textContent = tip.amt;
        tail.appendChild(sep);
        tail.appendChild(amt);
        row.appendChild(tail);
      }
      events.appendChild(row);
    });
    if (events.children && events.children.length) el.appendChild(events);

    if (clipped.more) {
      var extra = document.createElement("button");
      extra.type = "button";
      extra.className = "ht-pnl-tip-more";
      extra.textContent = "+" + clipped.more + " more";
      extra.setAttribute("aria-expanded", "false");
      function expand(ev) {
        if (ev && ev.preventDefault) ev.preventDefault();
        if (ev && ev.stopPropagation) ev.stopPropagation();
        el._htExpanded = true;
        el._htOver = true;
        var next = {};
        for (var k in model) next[k] = model[k];
        next.expanded = true;
        fill(el, next);
        if (el._htBox && !el._htBox.dock) {
          var pos = place(el, el._htBox.w, el._htBox.h, el._htBox.x, el._htBox.y);
          el.style.left = pos.left + "px";
          el.style.top = pos.top + "px";
        } else if (global.htPnlTooltip && global.htPnlTooltip.onReflow) {
          global.htPnlTooltip.onReflow();
        }
      }
      extra.addEventListener("click", expand);
      extra.addEventListener("mouseenter", expand);
      el.appendChild(extra);
    }

    if (model.change != null && isFinite(Number(model.change))) {
      var change = document.createElement("div");
      change.className = "ht-pnl-tip-change";
      var changeWords = document.createElement("span");
      changeWords.textContent = "Change ";
      var changeNum = document.createElement("span");
      changeNum.className = "ht-pnl-tip-num";
      changeNum.textContent = formatChange(model.change) || "";
      change.appendChild(changeWords);
      change.appendChild(changeNum);
      el.appendChild(change);
    }

    if (model.total != null && isFinite(Number(model.total))) {
      var total = document.createElement("div");
      total.className = "ht-pnl-tip-total";
      var words = document.createElement("span");
      words.textContent = "Running total ";
      var num = document.createElement("span");
      num.className = "ht-pnl-tip-num";
      num.textContent = formatRunningNumber(model.total) || "";
      total.appendChild(words);
      total.appendChild(num);
      el.appendChild(total);
    }

    if (model.pinned) {
      var close = document.createElement("button");
      close.type = "button";
      close.className = "ht-pnl-tip-x";
      close.setAttribute("aria-label", "Close");
      close.textContent = "\u00d7";
      close.addEventListener("click", function (ev) {
        if (ev && ev.preventDefault) ev.preventDefault();
        if (ev && ev.stopPropagation) ev.stopPropagation();
        if (global.htPnlTooltip && global.htPnlTooltip.onClose) global.htPnlTooltip.onClose();
      });
      el.appendChild(close);
    }

    var links = model.pinned && model.links;
    if (links && (links.day || (links.trades && links.trades.length) || links.more)) {
      var box = document.createElement("div");
      box.className = "ht-pnl-tip-links";
      if (links.day) addLink(box, links.day, "See this day");
      (links.trades || []).forEach(function (trade) {
        if (trade && trade.href) addLink(box, trade.href, trade.text || "See this trade");
      });
      if (links.more && links.more.href) {
        addLink(box, links.more.href, links.more.text || "+ more");
      }
      el.appendChild(box);
    }
  }

  function place(el, width, height, caretX, caretY) {
    var pad = 6;
    var gap = 12;
    var tipW = el.offsetWidth;
    var tipH = el.offsetHeight;
    var left = caretX + gap;
    if (left + tipW > width - pad) left = caretX - tipW - gap;
    if (left < pad) left = pad;
    if (left + tipW > width - pad) left = Math.max(pad, width - tipW - pad);
    var top = caretY - tipH / 2;
    if (top + tipH > height - pad) top = height - tipH - pad;
    if (top < pad) top = pad;
    return { left: Math.round(left), top: Math.round(top) };
  }

  function hostFor(chart) {
    var canvas = chart.canvas;
    var host = canvas.parentNode;
    if (host && getComputedStyle(host).position === "static") {
      host.style.position = "relative";
    }
    return host;
  }

  var cardEl = null;

  function cardFor(host) {
    if (cardEl && cardEl.isConnected !== false) return cardEl;
    var slot = pinSlot();
    var el = (slot && slot.querySelector(".ht-pnl-tip"))
      || (host && host.querySelector(".ht-pnl-tip"))
      || (document.querySelector && document.querySelector(".ht-pnl-tip"));
    if (!el) {
      el = document.createElement("div");
      el.className = "ht-pnl-tip";
      el.setAttribute("role", "tooltip");
      el.style.opacity = "0";
      if (host) host.appendChild(el);
    }
    cardEl = el;
    return el;
  }

  function pinSlot() {
    return document.getElementById("pnl-pin-slot");
  }

  function dockCard(el) {
    var slot = pinSlot();
    if (!slot) return false;
    if (slot.querySelectorAll) {
      slot.querySelectorAll(".ht-pnl-tip").forEach(function (node) {
        if (node !== el) node.remove();
      });
    }
    if (el.parentNode !== slot) slot.appendChild(el);
    slot.hidden = false;
    el.style.position = "relative";
    el.style.left = "0";
    el.style.top = "0";
    el.style.width = "100%";
    el.style.maxWidth = "none";
    el.setAttribute("role", "region");
    el.setAttribute("aria-label", "Selected day");
    return true;
  }

  function floatCard(el, host) {
    if (host && el.parentNode !== host) host.appendChild(el);
    el.style.position = "absolute";
    el.style.width = "";
    el.style.maxWidth = "";
    el.setAttribute("role", "tooltip");
    el.removeAttribute("aria-label");
    var slot = pinSlot();
    if (slot && !slot.querySelector(".ht-pnl-tip")) slot.hidden = true;
  }

  function hide(el) {
    if (!el) return;
    el._htExpanded = false;
    el._htOver = false;
    el._htPinned = false;
    markExpanded(el, false);
    markClass(el, "is-pinned", false);
    el.style.opacity = "0";
    el.setAttribute("hidden", "");
    el.setAttribute("role", "tooltip");
    el.removeAttribute("aria-label");
    var slot = pinSlot();
    if (slot) slot.hidden = true;
  }

  function scheduleHide(el) {
    clearTimeout(el._htHide);
    el._htHide = setTimeout(function () {
      if (el._htOver) return;
      hide(el);
    }, 220);
  }

  function bindCard(el) {
    if (el._htBound) return;
    el._htBound = true;
    el.addEventListener("mouseover", function () {
      el._htOver = true;
      clearTimeout(el._htHide);
    });
    el.addEventListener("mouseout", function (ev) {
      if (el._htPinned) return;
      var next = ev && ev.relatedTarget;
      if (next && el.contains && el.contains(next)) return;
      el._htOver = false;
      scheduleHide(el);
    });
    // A tap on a pinned link must not reach the canvas underneath.
    // The close button is the exception: its own handler dismisses.
    function keep(ev) {
      if (!el._htPinned) return;
      var target = ev && ev.target;
      if (target && target.closest && target.closest(".ht-pnl-tip-x")) return;
      if (ev && ev.stopPropagation) ev.stopPropagation();
    }
    el.addEventListener("pointerdown", keep);
    el.addEventListener("click", keep);
  }

  function paint(el, model, box) {
    if (el._htWhen !== model.when) {
      el._htExpanded = false;
      el._htWhen = model.when;
    }
    el._htBox = box;
    var shown = {};
    for (var k in model) shown[k] = model[k];
    shown.expanded = !!el._htExpanded;
    shown.pinned = !!model.pinned;
    fill(el, shown);
    el.removeAttribute("hidden");
    if (model.pinned && box && box.dock && dockCard(el)) {
      el.style.opacity = "1";
      return;
    }
    el.style.opacity = "0";
    var pos = place(el, box.w, box.h, box.x, box.y);
    el.style.left = pos.left + "px";
    el.style.top = pos.top + "px";
    el.style.opacity = "1";
  }

  function external(context, modelFor) {
    var chart = context.chart;
    var tooltip = context.tooltip;
    var host = hostFor(chart);
    if (!host) return;
    var pinned = document.querySelector(".ht-pnl-tip.is-pinned");
    if (pinned && pinned._htPinned) return;
    var el = cardFor(host);
    bindCard(el);
    if (el._htPinned) return;
    if (!tooltip || tooltip.opacity === 0) {
      scheduleHide(el);
      return;
    }
    clearTimeout(el._htHide);
    var model = modelFor(tooltip, chart);
    if (!model) {
      hide(el);
      return;
    }
    floatCard(el, host);
    paint(el, model, {
      w: host.clientWidth,
      h: host.clientHeight,
      x: tooltip.caretX,
      y: tooltip.caretY,
      dock: false
    });
  }

  function pin(chart, model, point) {
    var host = hostFor(chart);
    if (!host || !model) return null;
    var el = cardFor(host);
    bindCard(el);
    clearTimeout(el._htHide);
    el._htPinned = true;
    var pinned = {};
    for (var k in model) pinned[k] = model[k];
    pinned.pinned = true;
    // The pinned card sits under the plot so a second tap hits the
    // point, not a link drawn on top of it.
    paint(el, pinned, {
      w: host.clientWidth,
      h: host.clientHeight,
      x: point ? point.x : 0,
      y: point ? point.y : 0,
      dock: true
    });
    return el;
  }

  function unpin(chart) {
    if (!chart) return;
    var host = hostFor(chart);
    var slot = pinSlot();
    var all = document.querySelectorAll ? document.querySelectorAll(".ht-pnl-tip") : [];
    var keep = (cardEl && (!all.length || Array.prototype.indexOf.call(all, cardEl) >= 0))
      ? cardEl : (all[0] || null);
    Array.prototype.forEach.call(all, function (node) {
      if (node !== keep && node.remove) node.remove();
    });
    if (slot && slot.querySelectorAll) {
      slot.querySelectorAll(".ht-pnl-tip").forEach(function (node) {
        if (node !== keep && node.remove) node.remove();
      });
    }
    if (keep) {
      hide(keep);
      if (host) floatCard(keep, host);
      cardEl = keep;
    }
    if (slot) slot.hidden = true;
  }

  global.htPnlTooltip = {
    get colors() { return markerColors(); },
    formatDate: formatDate,
    formatRunningNumber: formatRunningNumber,
    formatChange: formatChange,
    wholeDollars: wholeDollars,
    clip: clip,
    fill: fill,
    place: place,
    external: external,
    pin: pin,
    unpin: unpin
  };
})(window);
