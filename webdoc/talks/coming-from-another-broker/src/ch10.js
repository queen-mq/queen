
  // ==== The end ====

  // ---- 9.1 The opening's boxes, removed one by one ----
  {
    const el = $("#removed");
    el.innerHTML = `<div class="demo-head"><span class="mono">next to your services, before and after</span></div>`;
    const grid = glueGrid(el, () => {});
    const verdict = h(`<p class="verdict">The same eight boxes as at the start.</p>`);
    const foot = h(`<div class="demo-foot"><span></span><div class="btns"><button class="btn primary" data-act="go">Remove them</button><button class="btn" data-act="reset">Reset</button></div></div>`);
    el.append(verdict, foot);
    const t = timers();
    const boxes = $$(".box", grid);
    const reset = () => {
      t.clear();
      boxes.forEach((b, i) => {
        b.classList.remove("struck", "on");
        b.innerHTML = `<span class="ch">${GLUE[i][2] ? `ch ${GLUE[i][2]}` : "all"}</span>${GLUE[i][0]}<small>${GLUE[i][1]}</small>`;
      });
      verdict.textContent = "The same eight boxes as at the start.";
      $('[data-act="go"]', el).disabled = false;
    };
    $('[data-act="go"]', el).addEventListener("click", () => {
      reset();
      $('[data-act="go"]', el).disabled = true;
      for (let i = 1; i < boxes.length; i++) t.after(i * 450, () => {
        boxes[i].classList.add("struck");
        verdict.textContent = GLUE[i][3];
      });
      t.after(boxes.length * 450 + 300, () => {
        boxes[0].classList.add("on");
        boxes[0].innerHTML = `<span class="ch">all</span>QueenMQ<small>one broker, plus the Postgres you already had</small>`;
        verdict.textContent = "Eight systems became one broker.";
        $('[data-act="go"]', el).disabled = false;
      });
    });
    $('[data-act="reset"]', el).addEventListener("click", reset);
    reset();
  }

  // ---- 9.2 Kafka clients and Queen clients on the same queue ----
  {
    const el = $("#port");
    const SERVICES = [["booking-api", "produces bookings"], ["confirm", "consumer group confirm"], ["analytics", "consumer group analytics"], ["emails", "consumer group emails"]];
    el.innerHTML = `
      <div class="demo-head"><span class="mono">topic bookings = queue bookings</span><span class="speed">click a service to move it</span></div>
      <div class="glue-grid"></div>
      <p class="verdict"></p>
      <div class="demo-foot"><span></span><div class="btns"><button class="btn" data-act="reset">Reset</button></div></div>`;
    const grid = $(".glue-grid", el), verdict = $(".verdict", el);
    let moved;
    const draw = () => {
      grid.innerHTML = "";
      SERVICES.forEach(([name, what], i) => {
        const b = h(`<button class="box pick ${moved[i] ? "on" : ""}"><span class="ch">${moved[i] ? "QueenMQ SDK" : "Kafka client"}</span>${name}<small>${what}</small></button>`);
        b.addEventListener("click", () => { moved[i] = !moved[i]; draw(); });
        grid.appendChild(b);
      });
      const n = moved.filter(Boolean).length;
      verdict.textContent = n === 0
        ? "Every service still speaks Kafka, now to QueenMQ's Kafka port."
        : n === SERVICES.length
          ? "Every service on the QueenMQ SDK. Nothing else had to change on the way."
          : `${n} moved, ${SERVICES.length - n} still on Kafka clients: all of them read and write the same queue.`;
    };
    const reset = () => { moved = SERVICES.map(() => false); draw(); };
    $('[data-act="reset"]', el).addEventListener("click", reset);
    reset();
  }

  // ---- 9.3 Two sub-clusters: add one, move a namespace, commit across both ----
  {
    const el = $("#subs"), t = timers();
    el.innerHTML = `
      <div class="demo-head"><span class="mono">one cluster</span><span class="speed">three namespaces, one application each</span></div>
      <div class="subs"></div>
      <p class="verdict"></p>
      <div class="demo-foot"><span></span><div class="btns">
        <button class="btn primary" data-act="add">Add three nodes</button>
        <button class="btn" data-act="move">Move tracking</button>
        <button class="btn" data-act="step">A step in both</button>
        <button class="btn" data-act="reset">Reset</button></div></div>`;
    const box = $(".subs", el), verdict = $(".verdict", el);
    const btn = (a) => $(`[data-act="${a}"]`, el);
    let two, moved;
    // chips: [name, class] of each sub-cluster; lit: the sub-clusters whose leader writes now.
    const draw = (chips, lit = []) => {
      box.innerHTML = "";
      chips.forEach((list, s) => {
        if (s === 1 && !two) {
          box.appendChild(h(`<div class="sub off"><span>Room for three more nodes, with their own leader and log.</span></div>`));
          return;
        }
        const full = s === 0 && !moved;
        const nodes = [1, 2, 3].map((n) => `<div class="node${n === 1 && lit.includes(s) ? " hl" : ""}"><b>node-${n}</b><span>${n > 1 ? "follower" : full ? "leader · full" : "leader"}</span></div>`).join("");
        const names = list.map(([name, cls]) => `<span class="chip ${cls || ""}">${name}</span>`).join("");
        box.appendChild(h(`<div class="sub"><div class="demo-head"><span class="mono">sub-cluster ${s}</span><span class="speed">one log, three copies</span></div><div class="nodes">${nodes}</div><div class="chips">${names}</div></div>`));
      });
    };
    const home = () => moved ? [[["shop"], ["billing"]], [["tracking", "me"]]] : [[["shop"], ["billing"], ["tracking", "me"]], []];
    const can = (add, move, step) => { btn("add").disabled = !add; btn("move").disabled = !move; btn("step").disabled = !step; };
    const reset = () => {
      t.clear();
      two = moved = false;
      draw(home());
      can(true, false, false);
      verdict.textContent = "One leader orders every write of shop, billing and tracking, and its machine is full.";
    };
    btn("add").addEventListener("click", () => {
      two = true;
      draw(home());
      can(false, true, false);
      verdict.textContent = "Three nodes joined as sub-cluster 1 and elected their own leader. No other node restarted, and nothing has moved yet.";
    });
    btn("move").addEventListener("click", () => {
      can(false, false, false);
      const coming = [home()[0], [["tracking", "ghost"]]];
      draw(coming);
      verdict.textContent = "1. Copy. Sub-cluster 1 receives a copy of tracking, while clients go on reading and writing.";
      t.after(2200, () => {
        draw(coming, [0]);
        verdict.textContent = "2. Follow. What clients write in the meantime is copied too, until the two are level.";
      });
      t.after(4400, () => {
        draw([[["shop"], ["billing"], ["tracking", "busy"]], [["tracking", "ghost"]]]);
        verdict.textContent = "3. Pause. Calls for tracking wait. The last changes are copied and the two sides compared.";
      });
      t.after(6000, () => {
        moved = true;
        draw([[["shop"], ["billing"], ["tracking", "done"]], [["tracking", "me"]]], [1]);
        can(false, false, true);
        verdict.textContent = "4. Hand over: one entry in one log. The old copy stays for an hour, in case you want to go back.";
      });
    });
    btn("step").addEventListener("click", () => {
      t.clear();
      can(false, false, false);
      const both = [[["shop"], ["billing", "me"]], [["tracking", "me"]]];
      draw(both, [0, 1]);
      verdict.textContent = "1. One transaction acks in billing and pushes in tracking. Each leader writes its part and holds it.";
      t.after(2200, () => {
        draw(both, [1]);
        verdict.textContent = "2. Both said yes. The decision to commit is written once, in one of the two logs.";
      });
      t.after(4400, () => {
        draw(both, [0, 1]);
        can(false, false, true);
        verdict.textContent = "3. Both apply it. All or nothing, as always. The commit takes about three and a half times as long as inside one.";
      });
    });
    btn("reset").addEventListener("click", reset);
    reset();
  }
