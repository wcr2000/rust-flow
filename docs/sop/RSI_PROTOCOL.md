# Recursive Self-Improvement (RSI) Protocol
Version 1.0.0 | Status: adopted — `docs/adr/ADR-040-recursive-self-improvement-loop.md`
Applies to: `rustflow-hourly-loop` (Hermes cron) and every run the maintainer authorizes
State: `docs/rsi/RSI_STATE.md`, `RSI_BACKLOG.md`, `RSI_EXPERIMENTS.md`, `RSI_BENCHMARKS.md`, `RSI_MEMORY.md`, `RSI_CHANGELOG.md`

## Purpose
ทำให้ระบบดีขึ้นทุก iteration อย่างวัดผลได้ ไม่ใช่ทำซ้ำงาน. RustFlow มีสองลูปที่ใช้ gate ชุดเดียวกัน:

- **Upstream parity loop** (`UPSTREAM_SYNC.md`): เอา change จาก Apache Airflow มาเป็นสเปก แล้วสร้างใหม่แบบ clean-room — คำถามคือ "upstream เปลี่ยนอะไร"
- **RSI loop** (เอกสารนี้): วัดระบบของเราเอง หาจุดอ่อน แล้วปรับปรุงให้ดีขึ้น — คำถามคือ "ระบบเรายังอ่อนตรงไหน"

งานหนึ่ง run ทำได้หนึ่งหน่วย: parity unit หรือ RSI unit อย่างใดอย่างหนึ่ง และต้องผ่าน gate เดียวกัน (`AGENTS.md`, `LICENSE_POLICY.md`, `BENCHMARK_PROTOCOL.md`, ADR)

## RSI Execution Loop

| ขั้น | ชื่อ | ทำอะไรจริงใน repo | หลักฐานที่ต้องมี |
|---|---|---|---|
| 1 | Observe | อ่าน `git log`, PR/issue ที่เปิด, `specs/*.md` Status, ADR ล่าสุด, `upstream/reports/`, `benchmarks/results/`, `docs/rsi/RSI_STATE.md` | state ที่ยืนยันจาก git/API ไม่ใช่จากรายงานเก่า |
| 2 | Evaluate | วัด baseline ด้วยคำสั่งใน `RSI_BENCHMARKS.md` และผล CI ล่าสุด | ตัวเลขที่รันจริงพร้อม commit |
| 3 | Identify | หาจุดอ่อน/คอขวด/ช่องว่างจากหลักฐานขั้น 2 และ incident/flake ที่เจอ | รายการที่อ้างหลักฐานได้ |
| 4 | Prioritize | จัดอันดับใน `RSI_BACKLOG.md` ด้วย impact, feasibility, cost, risk | ลำดับที่เขียนลงไฟล์ |
| 5 | Hypothesize | เขียนสมมติฐานที่วัดได้ + ผลที่คาดหวัง ลง `RSI_EXPERIMENTS.md` | E-xxx หนึ่งแถวก่อนเริ่มโค้ด |
| 6 | Implement | แก้ใน branch/worktree แยก การเปลี่ยนแปลงเล็กที่สุดที่พิสูจน์สมมติฐาน | diff + spec/เทสต์ตาม AGENTS.md |
| 7 | Validate | รัน gate จริง: fmt, clippy, test, cargo-deny; perf ต้องตาม BENCHMARK_PROTOCOL.md | ผลคำสั่งจริง ไม่ใช่คำอธิบาย |
| 8 | Compare | เทียบกับ stable ล่าสุด (main/tag) ในหน่วยเดียวกัน | ตาราง before/after |
| 9 | Select | เก็บเฉพาะที่ผ่านเกณฑ์; ไม่ผ่าน = revert และบันทึกเหตุผล | merge หรือ revert ที่ตรวจย้อนได้ |
| 10 | Learn | อัปเดต `RSI_MEMORY.md`, `RSI_CHANGELOG.md`, `RSI_STATE.md`; ถ้าเป็นการตัดสินใจออกแบบให้เพิ่ม ADR | ไฟล์ใน PR เดียวกัน |
| 11 | Repeat | run ถัดไปเริ่มจาก state ใหม่ + ความรู้สะสม | — |

## Improvement Scope
- ซอร์สโค้ดและอัลกอริทึม (scheduler, storage, executor, API)
- สถาปัตยกรรมและสัญญาระหว่าง module
- prompt/workflow ของ agent (cron prompt, skill)
- skill และ tool integration
- memory/context management ของลูป
- กลยุทธ์การวางแผนและการให้เหตุผลของ agent
- กรอบการทดสอบและการประเมินผล
- ความเร็วและทรัพยากรที่ใช้ (benchmark, CI time)
- ความปลอดภัยและความทนทาน
- เอกสารเทคนิค

ขอบเขตต้องไม่ขัดกับ product scope ใน `RUSTFLOW_PRD.md` (Rust-only, pipeline เป็น YAML, ไม่มี Python runtime — ADR-038) การขยาย scope เป็นการตัดสินใจของ maintainer ใน ADR ใหม่

## Improvement Acceptance Criteria
รับ candidate ก็ต่อเมื่อ:
- ทุก mandatory gate ผ่าน (CI: fmt, clippy, test, cargo-deny; benchmark ตาม `BENCHMARK_PROTOCOL.md` ถ้ามีคำอ้าง perf)
- metric เป้าหมายใน `RSI_BENCHMARKS.md` ดีขึ้นอย่างวัดได้ **หรือ** ข้อบกพร่องที่มีชื่อชัดถูกกำจัดพร้อมเทสต์ที่ fail ก่อนแก้
- ไม่มี regression ที่ยอมรับไม่ได้ (test, perf, พฤติกรรมที่สัญญาไว้ใน `specs/`)
- ข้อกำหนดด้านความปลอดภัยและความทนทานยังครบ
- ทำซ้ำได้ (คำสั่ง + ผล + commit บันทึกไว้)
- มีทาง rollback (revert commit หรือ tag ก่อนหน้า)

ห้ามแก้เกณฑ์การประเมินเพื่อให้คะแนนดีขึ้น — workflow, gate ใน `AGENTS.md`, `LICENSE_POLICY.md`, `BENCHMARK_PROTOCOL.md`, เอกสารนี้ และความคาดหวังของเทสต์เดิม เป็นข้อกำหนดที่ป้องกันไว้ (protected) การเปลี่ยนต้องมี ADR และ maintainer อนุมัติ

## Safety and Operational Constraints
- คงการกำกับโดยมนุษย์ตามที่เป็นอยู่: merge/PR ตามที่ maintainer อนุญาต, release หนึ่งครั้งต่อ run ตามที่อนุญาต; repo visibility, credentials/billing, protected policies และ production deployment เป็นอำนาจของ maintainer เท่านั้น
- ห้ามข้าม permission, sandbox หรือ security control; ทดลองใน branch/worktree แยกเท่านั้น
- งบประมาณ: หนึ่งหน่วยต่อ run, เพดาน 100 tool iterations ของลูป, release ไม่เกินหนึ่งครั้งต่อ run
- หยุดเมื่องบหมด หรือเมื่อไม่มี candidate ที่แสดงการดีขึ้นได้จริง แล้วรายงานตามตรง
- ห้าม cherry-pick ผล benchmark หรือรายงานตัวเลขที่ไม่ได้รัน; ตัวเลขภายในยังเป็นภายในจนกว่าจะเผยแพร่ตาม `BENCHMARK_PROTOCOL.md`

## Persistent Knowledge (`docs/rsi/`)
| ไฟล์ | เก็บอะไร | อัปเดตเมื่อ |
|---|---|---|
| `RSI_STATE.md` | สถานะระบบปัจจุบันและ iteration ล่าสุด/ถัดไป | ทุก iteration ที่มีการเปลี่ยนแปลงจริง |
| `RSI_BACKLOG.md` | โอกาสปรับปรุงที่จัดอันดับแล้วพร้อมคะแนน | เมื่อพบ/จัดลำดับ/ปิด candidate |
| `RSI_EXPERIMENTS.md` | สมมติฐาน, การทดลอง, ผลก่อน/หลัง | ก่อนเริ่ม implement และหลังวัดผล |
| `RSI_BENCHMARKS.md` | baseline และประวัติ metric (นิยามคงที่ + คำสั่งทำซ้ำ) | เมื่อวัด baseline/ผลใหม่ |
| `RSI_MEMORY.md` | บทเรียนที่พิสูจน์แล้วและนำกลับใช้ได้ | เมื่อจบ iteration ที่มีบทเรียน |
| `RSI_CHANGELOG.md` | สิ่งที่รับเข้าและสิ่งที่ปฏิเสธ | ทุก iteration |

ไฟล์ state อัปเดตใน PR เดียวกับงานที่รับเข้า (หลักฐานไปกับ diff) ส่วน experiment ที่ถูกปฏิเสธแต่มีคุณค่า บันทึกผ่าน docs-only PR

## Iteration Report
หลังทุก iteration รายงาน (ใน Discord ของลูป) ตามหัวข้อ:
1. หมายเลข iteration
2. ปัญหาที่พบ (หลักฐาน)
3. สมมติฐานการปรับปรุง
4. การเปลี่ยนแปลงที่ทำ (ไฟล์/commit/PR)
5. baseline metric
6. candidate metric
7. ผล regression และ security check
8. ตัดสินใจ: accepted หรือ rejected
9. บทเรียน
10. ข้อเสนอ iteration ถัดไป

## Initial Execution (สถานะ 2026-12-29)
ตรวจ repo ก่อนแก้ไข: baseline อยู่ใน `RSI_BENCHMARKS.md`, candidate แรกใน `RSI_BACKLOG.md`, การทดลองแรกใน `RSI_EXPERIMENTS.md` และ iteration RSI-000 (การรับโปรโตคอล) บันทึกใน `RSI_CHANGELOG.md` จากนั้นเริ่ม RSI-001 ภายในขอบเขตที่ได้รับอนุญาต — ห้าม deploy ขึ้น production โดยไม่ได้รับอนุมัติ
