---
name: triage-image-vulnerabilities
description: >-
  Triage the critical and high vulnerabilities that the image scan reports in the NVSentinel container images. Finds the findings that .openvex.json does not cover, collects evidence for each one, decides whether the image is affected, and adds OpenVEX statements for those that are not. Use this when the weekly or release image scan reports new critical or high alerts.
maturity: experimental
lifecycle: evergreen
api-version: nvsentinel.skills/v1
allowed-tools: Bash(scripts/openvex/*), Bash(python3 scripts/openvex/statements.py *), Bash(docker run *), Bash(docker image inspect *), Bash(jq *), Bash(make openvex-lint), Bash(gh workflow run *), Read, Grep
---

# Triage Image Vulnerabilities

## When to use

Use this skill when the image scan reports critical or high vulnerabilities that `.openvex.json` does not cover, for example after the weekly scan, after a release scan, or after a new advisory.

SECURITY.md is the source of truth: [Handle a Reported Vulnerability](../../../SECURITY.md#handle-a-reported-vulnerability) says which findings need a statement, and [Add a Statement](../../../SECURITY.md#add-a-statement) describes each field.

A statement records that the vulnerability does not affect the image. Write one only when the evidence shows that. When the vulnerable code runs and an attacker can reach it, the fix is an update of the dependency or the base image, not a statement.

## Inputs

- The images to triage, for example `ghcr.io/nvidia/nvsentinel/gpu-reset:main-6e388be`. The weekly scan scans the latest publish from `main`, tagged `main-<short commit>`.
- Docker, `jq` and `yq`. The images can be several GB. On a slow connection, run the scan on a CI runner instead.
- A checkout where `origin/main` is `NVIDIA/NVSentinel` `main`. In a clone of a fork, `origin` is the fork: fetch `main` of `NVIDIA/NVSentinel` and pass that ref to `statements.py` in step 6, as the step shows.

## Steps

1. Find the findings that the document does not cover:

   ```bash
   scripts/openvex/scan.sh IMAGE...
   ```

   For each image, the script prints the critical and high counts without and with `.openvex.json`, and one line for each finding left: vulnerability ID, package type, name, version, PURL and location. It counts like the weekly scan: the Grype version of `.versions.yaml`, only findings with a fix, and the severity from the CVSS score. Grype's own severity label can differ, so do not use it.

   When `scan.sh` cannot scan an image, for example the 25 GB NCCL images on a slow connection, scan its SBOM attestation instead. Save the output of the command in [SECURITY.md](../../../SECURITY.md#cyclonedx-sbom-software-bill-of-materials) as `IMAGE.cdx.json`, then scan it:

   ```bash
   docker run --rm -v "$PWD:/w" "anchore/grype:$(yq '.container_tools.grype' .versions.yaml)" \
     sbom:/w/IMAGE.cdx.json --only-fixed -o json=/w/IMAGE.json -o sarif=/w/IMAGE.sarif
   jq -r '(.runs[0].tool.driver.rules // [])[] | (.properties["security-severity"] | tonumber) as $s | select($s >= 7)
     | [.id, (if $s >= 9 then "critical" else "high" end)] | @tsv' IMAGE.sarif > IMAGE.ids
   jq -r --rawfile ids IMAGE.ids '($ids | split("\n") | map(select(length > 0) | split("\t") | {key: .[0], value: .[1]}) | from_entries) as $k
     | (.matches // [])[] | $k[.vulnerability.id + "-" + .artifact.name] as $sev | select($sev)
     | [.vulnerability.id, .artifact.purl, $sev] | @tsv' IMAGE.json | sort -u > IMAGE.findings
   ```

   `IMAGE.findings` has one line for each critical and high finding: the vulnerability ID, the PURL and the severity from the CVSS score, as `scan.sh` counts them. A package can match at more than one version, so check each PURL. The PURLs are the same as in an image scan. Grype does not apply `.openvex.json` to an SBOM, so leave out each finding that a statement already covers by vulnerability, image and PURL. For the counts of steps 7 and 8, count the lines of `IMAGE.findings` by severity: all of them for the count without the document, and those that no statement covers for the count with it.

   The SBOM gives the findings, not the evidence. Step 4 still needs the image. If you cannot get the image, keep its findings that need a new statement open, and list them in the output.

2. Read each advisory. Find what the vulnerable code is (a function, a module, a program) and what an attacker needs to reach it. Use the source of the advisory: the Ubuntu or Debian security tracker for `deb` packages, the Go vulnerability database (`https://vuln.go.dev/ID/<ID>.json`) for Go modules, GitHub advisories for `GHSA-` IDs.

   Check that the advisory matches the package. Scanners sometimes map an advisory to the wrong package, for example an advisory about a JavaScript package reported against zlib. Then the justification is `vulnerable_code_not_present`.

3. Find what the image runs: its `ENTRYPOINT`, its chart (`distros/kubernetes/`), and its source. Note each program it starts, and how: directly, through a shell, or with `exec`.

4. Collect the evidence for the kind of package:

   | Package | Evidence |
   |---|---|
   | Python package, or a library that a Python program can load | `scripts/openvex/trace.sh IMAGE [DOCKER-RUN-OPTION...] -- [COMMAND...]` runs the program and lists the Python distributions and OS packages its processes load. Run each mode of the program, as far as it gets without a GPU or a cluster. |
   | Library of a native binary | `ldd BINARY` in the image. Add the paths to a file and pass it to `trace.sh -l` to map them to packages. To find every program that links a library, run `ldd` on each ELF file of the image. `ldd` lists only the libraries that the binary links. It does not list the libraries that a program opens at run time with `dlopen`, for example `libibverbs`, which NCCL opens. Find those in the source or the documentation of the program. Some libraries also list them in an ELF note, which `readelf -n` prints: for example, the `.note.dlopen` of libsystemd lists the libraries that it can open. |
   | A loaded library, where only some functions are vulnerable | From the advisory or the source of the library, find how the vulnerable code is reached. Then run `readelf -W --dyn-syms` on each binary and library that the processes load, in an image that has binutils or on files copied out of the image with `docker cp`, to list the functions each one imports from the vulnerable library. Imports show only direct calls, so they support the decision but do not prove it. Conclude that the vulnerable code does not run only when the advisory or the source shows that it is reached only through functions that nothing in the image imports, looks up by name, or calls internally, for example from an initializer of a loaded library. |
   | Go module in a binary that NVSentinel does not build, for example kubectl | `govulncheck -mode=binary -show traces BINARY`, with the govulncheck version of `.versions.yaml`, lists potential matches: vulnerable functions that it finds in the binary, or, when it cannot read the symbols, those of the module. A listed function may run. A missing result does not show that the code cannot run, for example when the database does not have the advisory yet, or govulncheck cannot assess the module. Decide from the advisory and from how the image uses the binary. |
   | Program, for example perl, apt or curl | The programs that step 3 found, and the scripts they run. |

5. Decide for each finding. A finding in a dependency that the repository sets, in a `go.mod` or `poetry.lock` file, needs an update, not a statement, as [Handle a Reported Vulnerability](../../../SECURITY.md#handle-a-reported-vulnerability) says.

   | Evidence | Status | Justification |
   |---|---|---|
   | No process of the image loads or runs the vulnerable package | `not_affected` | `vulnerable_code_not_in_execute_path` |
   | The package is loaded, but the vulnerable functions are not called | `not_affected` | `vulnerable_code_not_in_execute_path` |
   | The vulnerable code is not in the image, or the advisory is about another package | `not_affected` | `vulnerable_code_not_present` |
   | The vulnerable code runs, but only input that an attacker cannot control reaches it | `not_affected` | `vulnerable_code_cannot_be_controlled_by_adversary` |
   | The vulnerable code runs, and an attacker can reach it | no statement | Stop. Report the finding, the evidence and the fixed version, and ask the maintainer whether to update the dependency or the base image. |

   For the third and fourth rows, write down why, because they rely on judgement. For example, the environment of a container comes from its pod spec, which only a user who can already run code in the container can change.

   A statement applies to every tag of the image. When several tags have the package at the same version, for example the DCGM 3.x and DCGM 4.x tags of gpu-health-monitor, collect the evidence for each of them. A statement has no tag, so it also hides the finding on the tags that you did not check: if the evidence does not cover every tag that has the package at that version, add no statement for that image and PURL.

   Evidence that covers only some code paths does not show that a package is never loaded. A trace without a GPU, for example, does not see the code that runs only on a GPU. Write a statement only when other evidence covers the paths that the trace did not reach, for example `ldd` of the libraries that those paths load. Otherwise keep the finding open. Name the paths and the evidence for them in the pull request.

6. Write one row for each finding to a TSV file, with five tab-separated fields: vulnerability ID, image, PURL, justification and impact statement. Copy the ID and the PURL from the output of step 1. Keep the impact statement to the reason, in one or two sentences, for example `libxml2 is a library of the base image that no NVSentinel process loads.` Use the same sentence for findings that have the same reason.

   ```bash
   python3 scripts/openvex/statements.py add rows.tsv
   make openvex-lint
   ```

   The script merges the rows into `.openvex.json`: one statement for each vulnerability and justification, with one product for each image. It formats the document and sets its version to one more than on `origin/main`. In a clone of a fork, fetch `main` of `NVIDIA/NVSentinel` first, and put `--base-ref` before `add`. Add the `upstream` remote if the clone does not have it:

   ```bash
   git remote add upstream https://github.com/NVIDIA/NVSentinel.git
   git fetch upstream main
   python3 scripts/openvex/statements.py --base-ref upstream/main add rows.tsv
   ```

7. Run step 1 again on the same images. Each image shows 0 critical and 0 high with the document, except the findings that step 5 stopped on. For an image that you scanned from its SBOM, check that a statement covers each finding, as in step 1.

8. Open a pull request with `.openvex.json`. A maintainer reviews each statement, so its description holds the evidence: for each reason, the findings it covers and how step 4 showed it, and the code paths that the evidence did not cover. Include the counts of step 1 and step 7 for each image.

9. Run the scan of the weekly workflow with the document of the pull request. The copy of the pull request in `NVIDIA/NVSentinel`, the branch `pull-request/` followed by the number of the pull request, has the workflow and the document. For pull request 2662:

   ```bash
   gh workflow run "Weekly Image Scan" -R NVIDIA/NVSentinel --ref pull-request/2662
   ```

   The run uses the workflow, the `security-scan` action and the scripts of that branch, with a token that can write code scanning alerts. Before you run it, compare `.github/workflows/image-scan.yml`, `.github/actions/security-scan/` and `scripts/` on the branch with `main`, and do not run it if the pull request changes them in a way that you have not reviewed.

   The branch exists after the pull request is copied: at once for a trusted author, otherwise after a maintainer comments `/ok to test`. The run scans the images of the latest publish from `main` on the CI runners, so it also covers the images that are too large to scan locally. It does not scan other images, for example those of a release tag: check those with step 7. It files its results under that branch, so the alerts of `main` do not change. In the run summary, the Critical and High columns of each image show 0, except the findings that step 5 stopped on. The summary also counts medium, low and unknown findings, so the total can be more than 0. Add the link of the run to the description of the pull request.

   Running a workflow needs write access to `NVIDIA/NVSentinel`. Without it, ask a maintainer to run the command and to share the link of the run.

## Output

Report:

- for each image, the critical and high counts without and with the document
- the statements added, grouped by reason
- the findings that need an update instead, with the evidence and the fixed version

## Next skill to run

- `prune-openvex-statements`, when a base image or a dependency changed since the last statements were written

## References

| Topic | Reference |
|---|---|
| Policy and fields (source of truth) | [SECURITY.md](../../../SECURITY.md#handle-a-reported-vulnerability) |
| OpenVEX justifications | [OpenVEX specification](https://github.com/openvex/spec/blob/main/OPENVEX-SPEC.md#status-justifications) |
| Scripts | `scripts/openvex/` |
| Image list of a publish | `scripts/published-images.sh` |
