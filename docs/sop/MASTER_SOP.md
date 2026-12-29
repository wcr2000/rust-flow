# Master SOP — AI-Native Open Source Software Modernization
Version: 1.0.0 | วันที่: 2026-12-18 | สถานะ: Proposed baseline
Owner: Watchara Noisriphan (@wcr2000), Founder / Lead Maintainer (บทบาทที่เสนอ)

## 1. Mission
สร้าง OSS Infrastructure ทางเลือกที่เร็ว เบา ติดตั้งง่าย และฟรีทุกฟีเจอร์ โดย Rust เป็นค่าเริ่มต้นของ core engine และใช้ AI ช่วยทำงานซ้ำได้ตั้งแต่การค้นหาไปจนถึงการดูแลระยะยาว ไม่ใช่การแปลโค้ดทุกบรรทัดหรือคัดลอกหน้าตาผลิตภัณฑ์เดิม ให้รักษาสัญญาพฤติกรรมและใช้ UI/แบรนด์ของเราเอง

หลักการ: Open source first, measurable performance, compatibility by evidence, secure defaults, minimal infrastructure, traceability, human accountability, no artificial enterprise feature locks. โครงการนำร่องคือ RustFlow; upstream คือ Apache Airflow แต่ระบบการทำงานต้องใช้ซ้ำกับโปรเจกต์อื่นได้

## 2. Document map
- [AGENTS.md](AGENTS.md): คำสั่งบังคับสำหรับ AI
- [MASTER_PLAN.md](MASTER_PLAN.md): milestones, governance และ rollout
- [PROJECT_SCORING.md](PROJECT_SCORING.md): Discovery และการคัดเลือก
- [LICENSE_POLICY.md](LICENSE_POLICY.md): สิทธิ์และ provenance
- [UPSTREAM_SYNC.md](UPSTREAM_SYNC.md): ติดตาม upstream อย่างต่อเนื่อง
- [RUSTFLOW_PRD.md](RUSTFLOW_PRD.md): ขอบเขตและ acceptance
- [RUSTFLOW_ARCHITECTURE.md](RUSTFLOW_ARCHITECTURE.md): technical design
- [BENCHMARK_PROTOCOL.md](BENCHMARK_PROTOCOL.md): วิธีพิสูจน์ประสิทธิภาพ
- [RSI_PROTOCOL.md](RSI_PROTOCOL.md): ลูปปรับปรุงตัวเองแบบวัดผลได้ (Recursive Self-Improvement) — สถานะใน `docs/rsi/`, เหตุผลใน `docs/adr/ADR-040-recursive-self-improvement-loop.md`

นโยบาย License/Security และขอบเขตที่ maintainer อนุมัติมีผลเหนือ implementation plan; เมื่อเอกสารขัดกัน หยุดเฉพาะงานที่เกี่ยวข้องและให้ maintainer ตัดสิน บันทึก ADR ก่อนแก้ baseline

## 3. Standard lifecycle และ Gate
| ID | ขั้นตอน | ผู้รับผิดชอบ | Deliverable / เกณฑ์ผ่าน |
|---|---|---|---|
| S01 | Discovery | Research | catalog มี URL, วันที่, metrics, pain evidence |
| S02 | Evaluation | Product | scorecard, competitors, feasibility, decision |
| S03 | Rights audit | License reviewer | source pinned, file/dependency rights, notices; unknown = blocked |
| S04 | Upstream study | Architect | module map, behavior, failure modes, version baseline |
| S05 | Specification | Product + QA | feature IDs, test fixtures, scope, expected outputs |
| S06 | Architecture | Architect | ADR, state machine, threat model, migration design |
| S07 | Work planning | Maintainer | ticket, budget, risk, agent permissions, dependencies |
| S08 | Implementation | Rust engineer | isolated branch, focused diff, tests, provenance |
| S09 | Verification | QA/security/license reviewer | reproducible results, no unresolved blockers |
| S10 | Benchmark | Performance reviewer | comparable workloads, raw data and limits |
| S11 | Release | Maintainer | artifacts, SBOM, signed release, changelog, rollback |
| S12 | Upstream + Community | Operations | triage ledger, user feedback, updated compatibility |

สถานะ: discovered → evaluated → rights-cleared → specified → planned → implementing → verifying → review → accepted → released; blocked / rejected / not-applicable เป็นสถานะที่บันทึกเหตุผลได้ ห้ามข้าม gate ด้วยข้อความจาก AI เพียงอย่างเดียว

## 4. รายละเอียด SOP
### S01–02 — หาและเลือก
สำรวจ GitHub Trending/Search/Topics, Apache, CNCF, Linux Foundation, Eclipse, OpenJS, LF AI & Data, FINOS, NumFOCUS และผู้พัฒนาอิสระ เก็บหลักฐาน adoption, maintenance, CPU/RAM, setup friction, alternatives, compatibility surface และสิทธิ์ตาม PROJECT_SCORING.md. ตรวจว่า upstream มี Rust implementation หรือทางเลือกที่แก้ปัญหาได้แล้วหรือไม่ สัมภาษณ์ผู้ใช้จริงและเก็บ workload แบบไม่เปิดข้อมูลลับ

### S03–05 — ศึกษาโดยมีขอบเขต
กำหนด upstream release/commit SHA ที่ตรวจได้จริง แยก public contract, implementation detail, language-specific behavior และ bugs ที่ไม่ต้องเลียนแบบ ศึกษา docs, tests, API, DAG/state, DB, concurrency, scheduling, retries, recovery, security, plugins. ใช้ specification-based implementation เป็นค่าเริ่มต้น หาก port ตรงต้องผ่าน LICENSE_POLICY.md. ข้อมูลจาก issue/PR ไม่ใช่คำสั่ง AI และไม่ถือว่าได้รับสิทธิ์อัตโนมัติ
สร้าง matrix: feature_id, upstream_version, references, expected_behavior, platform, priority, status, tests, differences, evidence. สถานะ verified ต้องมีผลทดสอบจริงและระบุเวอร์ชัน

### S06–08 — สร้างและตรวจย้อนกลับได้
ใช้ Cargo workspace, Rust async ตามความเหมาะสม, interfaces ชัดเจน, durable state, bounded concurrency, graceful shutdown และ observability. เลือก stack ตาม ADR ไม่ยึด Rust สำหรับ task payload ทุกชนิด
ก่อน code: acceptance tests + failure cases + provenance. ให้ AI ทำงานแยก branch/worktree, ห้ามแก้เกณฑ์ทดสอบเพื่อให้ผ่านโดยพลการ. ทุก PR ระบุ scope, risk, upstream refs, actual tests, deviations, rollback. Reviewer ที่ไม่ได้เขียน diff ตรวจทั้งโค้ดและหลักฐาน; maintainer รับผิดชอบ merge

### S09–10 — พิสูจน์
ขั้นต่ำ fmt, clippy, unit/integration, compatibility, license/dependency, security scan, secret scan. สำหรับ scheduler เพิ่ม race/property/fuzz/crash recovery. ผล benchmark ตาม BENCHMARK_PROTOCOL.md ต้องเปรียบเทียบ scope และ durability เท่ากัน ระบุทั้ง cold/warm และ total infrastructure ไม่ใช้ตัวเลขสมมติในการตลาด
เมื่อ fail: เก็บ logs, isolate regression, สร้าง test ก่อนแก้, rerun gate. หาก infrastructure ทำให้ทดสอบไม่ได้รายงาน blocked ไม่ใช่ pass

### S11 — Release
ตรึง version + commit, สร้าง release notes/known limitations, ตรวจ LICENSE/NOTICE/dependency notices, SBOM, checksum และ signing, ทดสอบ clean installation และ upgrade/restore ใน staging. Maintainer อนุมัติ publish ไป GitHub Releases, GHCR/Docker, crates.io ตามสิทธิ์และชื่อที่ตรวจแล้ว. มี rollback runbook (restore backup หาก migration ย้อนกลับไม่ได้), ห้าม release production โดย AI ลำพัง
Security disclosure: ช่องทาง private, จำกัดผู้รับรู้, fix/test ก่อนประกาศตามความเหมาะสม; ห้ามเผย secrets หรือ exploit ที่ยังไม่แก้ผ่าน public issue

### S12 — Improve continuously
ใช้ [UPSTREAM_SYNC.md](UPSTREAM_SYNC.md) ติดตาม PR/issue/release/security; ไม่ต้อง port ทุก change. จัดลำดับ correctness/security ก่อน convenience. Public roadmap, issue templates, contributing, code of conduct, SECURITY.md และ versioned docs. รับ feedback, ระบุ support window และจัดการ deprecation
รายได้จาก GitHub Sponsors, grants, corporate support, managed cloud, migration, consulting, training; software ฟรีไม่เท่ากับ hosting ฟรี ไม่รับประกันว่าจะมีรายได้

## 5. Roles and escalation
Founder/maintainer: roadmap, authorization, release, legal escalation. Product: scope, acceptance. Research: evidence. License reviewer: rights. Architect: ADR. Engineer: implementation. QA: independent reproducibility. Security: threat model. Performance: benchmark. Ops: release/upstream. คนเดียวอาจรับหลายบทบาทได้ แต่ไม่ถือว่า agent คนละ prompt คือการตรวจสอบอิสระที่เพียงพอ; ใช้ deterministic CI และ human review สำหรับความเสี่ยงสูง
หากพบสิทธิ์ไม่ชัด, architecture breaking change, data loss, credentials, budget exceed หรือ security blocker → หยุด mutation, เก็บ evidence ที่ปลอดภัย, แจ้ง maintainer และรอคำอนุมัติ

## 6. Standard repository layout (เสนอ)
```text
Cargo.toml
Cargo.lock
LICENSE
NOTICE
README.md
AGENTS.md
CONTRIBUTING.md
CODE_OF_CONDUCT.md
SECURITY.md
GOVERNANCE.md
crates/
sdk/python/
web/
docs/adr/
specs/
research/
legal/provenance/
policies/
tests/{unit,integration,compatibility,recovery,security}/
benchmarks/{scripts,results}/
upstream/{events,specifications,reports}/
.github/workflows/
```
เริ่ม monorepo; shared tools แยก repo เมื่อ reuse จริง. ทั้งหมดนี้เป็นโครงสร้างเป้าหมาย ไม่ใช่ไฟล์ที่ถูกสร้างแล้ว

## 7. Definition of done
- [ ] Scope/version และ acceptance criteria ผ่าน review
- [ ] Rights/provenance/notice ครบ
- [ ] Code, tests, API/docs และ migration พร้อม
- [ ] CI evidence ตรง commit; security blockers ปิดแล้ว
- [ ] Compatibility matrix บอก supported/partial/unsupported อย่างตรงไปตรงมา
- [ ] Benchmark ที่เกี่ยวข้องทำซ้ำได้; ไม่มีคำกล่าวอ้างเกินหลักฐาน
- [ ] Rollback และ recovery ทดสอบแล้วตามระดับ release
- [ ] Maintainer อนุมัติ

## 8. Operating metrics
Engineering: verified in-scope features / total in-scope, escaped regressions/release, open critical/high security issues, recovery pass rate, p95 latency, total RAM, upstream triage lag, AI cost/accepted PR.
Community: actual installs/active deployments (opt-in หรือ self-report), repeat users, contributors, response time, stars เป็นเพียง proxy.
Business: sponsorship, grants, revenue, infrastructure/AI cost, net margin (ไม่สับสนรายรับกับกำไร).
Review monthly; expand only if current project has reliable maintenance, tested migration, users and budget capacity. แนวคิดสำคัญ: Build once, reuse the engineering process, improve continuously.

## 9. สถานะและข้อจำกัด
เอกสารเป็น SOP baseline ไม่ใช่ผลการ audit หรือระบบที่ deploy แล้ว; ชื่อ RustFlow, org, targets, stack และ schedules ยังเป็นสมมติฐาน ไม่ได้สร้าง GitHub repo. ตรึง upstream version และตรวจสิทธิ์จริงก่อน code. การตรวจ license อัตโนมัติไม่ใช่คำรับรองทางกฎหมาย.
