# Project Agents.md Guide

This is a [MoonBit](https://docs.moonbitlang.com) project.

You can browse and install extra skills here:
<https://github.com/moonbitlang/skills>

## Project Structure

- MoonBit packages are organized per directory; each directory contains a
  `moon.pkg` file listing its dependencies. Each package has its files and
  blackbox test files (ending in `_test.mbt`) and whitebox test files (ending in
  `_wbtest.mbt`).

- In the toplevel directory, there is a `moon.mod` file listing module
  metadata.

## Coding convention

- MoonBit code is organized in block style, each block is separated by `///|`,
  the order of each block is irrelevant. In some refactorings, you can process
  block by block independently.

- Try to keep deprecated blocks in file called `deprecated.mbt` in each
  directory.

## Commit convention

一个提交 = 一个**内聚的功能模块**。判据是「这个模块能否被独立 review / 独立回滚」，
并且**该提交必须能独立编译通过**（不要把「先提的引用了后提的符号」这种顺序依赖带进历史）。

- 做：`feat(m1): 协议消息层`、`feat(m1): HTTP 登录鉴权`、`feat(m1): 连接握手与请求收发`
      —— 三个内聚模块，各自独立编译，按依赖顺序提交
- 做：`docs: 设计文档初稿（架构与阶段划分）`（文档成稿属于同一个单元）
- 不做：把一次改动拆成 `docs: 加设计文档` + `docs: 修正设计文档里的一处决策`
- 不做：为了凑条数把同一个模块的十几个文件按文件类型拆开
- 不做：`wip`、`update`、`fix typo` 单独成条；空提交无条件禁止
- 边界：模块之间有真实依赖时（如 auth 依赖 types 的新字段），把依赖侧的小改动并入消费侧提交，
  不要单独提一个「加个字段」的提交

提交信息格式：`<type>(<scope>): <中文摘要>`，body 用要点说明「为什么」。
type 取 `feat` / `fix` / `docs` / `refactor` / `test` / `chore` / `perf`。

> 之所以强调粒度：`git log` 读起来应当就是项目的推进过程。里程碑之间切开便于追踪，
> 同一次改动不碎成多条便于 review 与回滚；两者冲突时以「能否独立 review」为准。

## Tooling

- `moon fmt` is used to format your code properly.

- `moon ide` provides project navigation helpers like `peek-def`, `outline`, and
  `find-references`. See $moonbit-agent-guide for details.

- `moon info` is used to update the generated interface of the package, each
  package has a generated interface file `.mbti`, it is a brief formal
  description of the package. If nothing in `.mbti` changes, this means your
  change does not bring the visible changes to the external package users, it is
  typically a safe refactoring.

- In the last step, run `moon info && moon fmt` to update the interface and
  format the code. Check the diffs of `.mbti` file to see if the changes are
  expected.

- Run `moon test` to check tests pass. MoonBit supports snapshot testing; when
  changes affect outputs, run `moon test --update` to refresh snapshots.

- Prefer `assert_eq` or `assert_true(pattern is Pattern(...))` for results that
  are stable or very unlikely to change. For snapshot tests that record
  structured debugging output, derive `Debug` and use `debug_inspect`, rather
  than deriving `Show` for debugging. For solid, well-defined results (e.g.
  scientific computations), prefer assertion tests. You can use
  `moon coverage analyze > uncovered.log` to see which parts of your code are
  not covered by tests.
