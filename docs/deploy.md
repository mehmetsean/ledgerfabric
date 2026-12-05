# Deploy as code

Nothing here has run on Microsoft Fabric. The code builds a plan, checks the parameter file and calls the fabric-cicd functions, and the tests call a fake workspace in place of a real one. No deploy was sent.

Where this page says a behavior was read in the fabric-cicd 1.4.0 code, the named file is in the installed package. To print the folder of that package, run `.venv/bin/python -c "import fabric_cicd, pathlib; print(pathlib.Path(fabric_cicd.__file__).parent)"`.

## Files

- `workspace/parameter.yml`: the fabric-cicd parameter file, read from the root of the workspace folder `workspace/`. Two entries for the environments `PPE` and `PROD`:
  - `find_replace`: the all-zero workspace id in the pipeline JSON is replaced by `$workspace.$id`, which the fabric-cicd documentation (https://microsoft.github.io/fabric-cicd/latest/how_to/parameterization/) describes as resolving to the target workspace at deploy time (not verified here).
  - `key_value_replace`: the pipeline parameter default `$.properties.parameters.environment.defaultValue` is set to `PPE` or `PROD`.
- `deploy/pl_ledger_daily.schedule.json`: the schedule of the pipeline, kept apart from the item folder. It is disabled.
- `src/ledgerfabric/deploy.py`: the checker, the plan and the wrapper.

The file holds no tenant id, workspace id or secret. The checker rejects a search text or a replacement that holds an id-like value (32 hex digits, with or without the GUID hyphens) other than the all-zero placeholder, or one of the words secret, password or token. It does not read YAML comments.

The queryset `qs_events` needs no entry in `parameter.yml`. Read in the fabric-cicd 1.4.0 code (`fabric_cicd/_items/_kqlqueryset.py`, function `replace_cluster_uri`) and not run: when a data source has an empty `clusterUri`, fabric-cicd finds the KQLDatabase in the folder whose `logicalId` equals `databaseItemId` and fills `clusterUri` from that deployed database at publish time.

## Check and dry run

`make plan` runs `python -m ledgerfabric.deploy workspace`. It checks `parameter.yml`, the item folders and the schedule files (each pipeline needs `deploy/<name>.schedule.json` whose `item` is `<name>`), then prints the plan for `PPE` and `PROD`. Add a second argument (`python -m ledgerfabric.deploy workspace PROD`) for one environment. It exits 1 and prints each problem when a check fails, and also when it gets more than two arguments. A hidden folder, or a folder name with control characters, in the workspace folder `workspace/` stops the plan and the deploy. The output for `PPE` is:

```
environment PPE
publish Eventhouse eh_ledger
publish Environment env_ledgerfabric
publish KQLDatabase kdb_events
publish Lakehouse ledger (shell only)
publish Notebook nb_bronze_load
publish Notebook nb_gold_build
publish Notebook nb_maintenance
publish Notebook nb_quality
publish Notebook nb_silver_merge
publish Notebook nb_stream_events
publish DataPipeline pl_ledger_daily
publish KQLQueryset qs_events
publish Warehouse wh_ledger (shell only, no DDL)
replace in pl_ledger_daily.DataPipeline: 5 hit(s) of 00000000-0000-0000-0000-000000000000 with $workspace.$id
set in pl_ledger_daily.DataPipeline: $.properties.parameters.environment.defaultValue from DEV to PPE
bindings: fabric-cicd replaces the notebook lakehouse and environment ids itself, so no replace line shows them
unpublish orphans: needs a live workspace, not run
not run: nothing is sent to Fabric
```

The publish lines are sorted by name. They do not state the order in which fabric-cicd publishes.

The Warehouse is published as a shell only: fabric-cicd 1.4.0 creates the item with its name and description (and a creation payload when its `.platform` file holds one, read in `_items/_warehouse.py`) and sends no definition for the item types in `SHELL_ONLY_PUBLISH` (`constants.py`, line 227, `Lakehouse` and `Warehouse` among them), and `_publish_item` in `fabric_workspace.py` (line 768) uses that list to leave out the item files. So the deploy creates no `dw` table and no `dw.usp_load_ledger` in the Warehouse, and the pipeline step `wh_load_ledger` is expected to fail after a plain deploy. This was read in the fabric-cicd 1.4.0 code, not run. Check: print the package folder with the command above, then run `grep -n -A5 SHELL_ONLY_PUBLISH <folder>/constants.py` and `grep -n SHELL_ONLY_PUBLISH <folder>/fabric_workspace.py`. `tests/test_deploy.py::test_the_plan_marks_every_shipped_kind_fabric_cicd_publishes_as_a_shell` checks that the installed fabric-cicd lists `Lakehouse` and `Warehouse` there and that deploy.SHELL_ONLY marks both; the plan lines are checked by tests/test_deploy.py::test_plan_lines_for_both_environments_match_hand_derived_text. The lakehouse `ledger` loses nothing by this: its folder holds only `.platform` (check: `find workspace/ledger.Lakehouse -type f`). See [docs/adr/0018-warehouse-shell-publish.md](adr/0018-warehouse-shell-publish.md) and the proof run in [proof.md](proof.md).

The plan prints the `bindings:` line only when a notebook in the folder binds a lakehouse or an environment in the first `META` block of its `notebook-content.py`, and it names only the kinds it finds, so a folder without notebooks or without bindings gets no such line (`tests/test_deploy.py::test_plan_has_no_bindings_line_without_notebooks`, `tests/test_deploy.py::test_plan_names_only_the_bindings_the_notebooks_hold`). For the shipped folder the line is there because the notebook bindings to the lakehouse `ledger` and the environment `env_ledgerfabric` are not `parameter.yml` entries: fabric-cicd replaces those ids itself while it publishes, so the plan has no `replace in` line for them ([docs/adr/0017-notebook-bindings.md](adr/0017-notebook-bindings.md)). The orphan line cannot be filled from files: the fabric-cicd documentation describes orphans as items that exist in the target workspace and not in the folder (not verified here).

## Parameter checker rules

Rule names as the checker reports them: `shape`, `section`, `section_type`, `entry_type`, `missing_key`, `unknown_key`, `text`, `regex`, `replace_type`, `environment`, `value_type`, `real_id`, `secret_word`, `item_type`, `item_name`, `key_form`, `not_found`, `parse`.

Limits of the checker:

- It knows only the two sections `find_replace` and `key_value_replace`. Other fabric-cicd sections count as unknown.
- `item_type` and `item_name` are required and must be one text each, and a folder named `<item_name>.<item_type>` must be in the list of the workspace folder, with the same letter case. The checker compares the listed names and does not look up a path, because a lookup on a file system that ignores letter case, such as the macOS default, would find `PL_LEDGER_DAILY` too. fabric-cicd 1.4.0 compares `item_name` with `==` (read in its `_parameter/_utils.py`, function `_find_match`, not run). `parameter.yml` and the `deploy` folder are found the same way.
- The file must hold at least one section.
- `is_regex` must be absent or the text `"false"` in any letter case, such as `"False"`. A YAML boolean is rejected. `find_key` must be a plain dotted path such as `$.a.b`.
- Every replace value must exist for both `PPE` and `PROD`.
- Files in an item folder whose name ends in `.platform`, and files that are larger than 1 MiB, are not UTF-8 or are links, are skipped without a message by the text search, so hit counts and `find_replace` leave them out. fabric-cicd 1.4.0 replaces no text in a file whose path ends in `.platform` (read in its `fabric_workspace.py`, not run). For `key_value_replace`, only the `.json` files of the item are read, in sorted order until one holds the key. fabric-cicd 1.4.0 also applies it to other files that hold a JSON or YAML mapping or list, except `.platform` files; this checker does not read those. A `.json` file read this way that cannot be read or parsed (a byte order mark, deep nesting, a repeated key, too large, a link) is reported as `parse`.
- fabric-cicd has its own validation, which this check does not copy. A test runs the offline function `validate_parameter_file` of fabric-cicd 1.4.0 on the shipped file for `PPE` and `PROD`. That is not a deploy.

## Text replacement model

`replace_text(text, find, replace)` is a standalone model of a plain text replacement. Neither the plan nor `deploy` calls it, and it is not the fabric-cicd code. Both texts must be non-empty. Run twice it gives the same text when the replacement shares no character with the search text (`tests/test_deploy.py::test_property_6_model_is_idempotent_without_shared_characters`, a hypothesis test). The weaker rule "the replacement does not contain the search text" is not enough: replacing `ab` by `b` in `aab` gives `ab`, and a second run gives `b`. An empty replacement is refused for the same reason: removing `ab` from `aabb` gives `ab`, and a second run gives an empty text. `tests/test_deploy.py::test_replace_text_can_run_twice_when_the_result_forms_the_search_text` and `tests/test_deploy.py::test_an_empty_replacement_is_refused_because_it_is_not_idempotent` pin the two examples. A replacement that contains the search text, such as `a` to `aa`, grows on every run.

## Wrapper around fabric-cicd

`deploy(api, root, environment, workspace_id, credential, remove_orphans=False)` first checks the environment, `parameter.yml`, the item folders, the schedule files and the workspace id (a GUID other than the all-zero placeholder), and makes no call when a check fails. Then it builds `FabricWorkspace` with `repository_directory`, `item_type_in_scope`, `environment`, `workspace_id` and `token_credential`, calls `publish_all_items`, and calls `unpublish_all_orphan_items` only when `remove_orphans` is true, after the publish. The credential comes from the caller. The module reads no environment variable and stores nothing.

Limits of the orphan removal, read in the fabric-cicd 1.4.0 code and not run: it visits only item types in `item_type_in_scope`, and the wrapper builds that list from the folders still present. When the last item of a type is removed from the folder, its deployed copy is therefore not removed. The same code also skips orphans of some types, `Lakehouse`, `Warehouse`, `Eventhouse` and `KQLDatabase` among them, unless a feature flag is on, and the wrapper sets no flag.

fabric-cicd is pinned at 1.4.0 in the extra `deploy` and in the dev extra, and `real_api()` imports it inside one function. The tests run the wrapper against a fake workspace that records its calls. One test binds the arguments the wrapper passes to the signatures of the installed fabric-cicd. The CLI has no deploy command and deploys nothing. The wrapper publishes when code calls `deploy` with `real_api()`. The proof script does that behind `--execute` ([proof.md](proof.md)); it has not been run.

## Schedule file

The format of `deploy/pl_ledger_daily.schedule.json` is not confirmed. The fields (`jobType`, `enabled`, a daily `configuration` with `times`, `startDateTime`, `endDateTime` and `localTimeZoneId`) are written without a sample from Fabric: no export and no API response was compared. The checker tests only our own rules: a file for each pipeline, with the file name and `item` in the same letter case as the pipeline folder, a known pipeline, `jobType` `Pipeline`, a boolean `enabled`, the type `Daily`, valid `HH:MM` times and a start before the end, both with a time zone offset or both without. Each problem names the file. The rule names are `missing`, `file_name`, `shape`, `unknown_key`, `item`, `job_type`, `enabled`, `type`, `zone`, `window` and `times`. Creating the schedule through the API is not coded. The schedule file holds no parameters, and with an empty `batch_id` the notebooks take the batch from the trigger time, see [pipeline.md](pipeline.md); what Fabric passes to a scheduled run is not checked on Fabric.

## Deployment pipelines (portal and API, not coded)

Fabric deployment pipelines are a different tool from fabric-cicd. This section repeats what the Learn page https://learn.microsoft.com/en-us/fabric/cicd/deployment-pipelines/intro-to-deployment-pipelines describes; none of it is verified here. A pipeline has stages such as development, test and production, and a workspace is assigned to each stage. Content moves from one stage to the next in the portal or through the deployment pipelines REST API, and deployment rules change items such as data source or parameter values per stage. This repo describes these portal and API steps and does not code them. The Warehouse Git integration page (https://learn.microsoft.com/en-us/fabric/data-warehouse/git-integration) marks Warehouse as preview; the details may change.

| | fabric-cicd with `parameter.yml` | Deployment pipelines |
| --- | --- | --- |
| Source | the item folders in Git | the content of a workspace |
| Per environment values | `parameter.yml` in Git | rules set in the portal or API |
| Checked here | parameter checker, plan, fake workspace | not coded |

## Not run

- A deploy with fabric-cicd to a real workspace.
- The schedule file against the Fabric API.
- The orphan removal.
- Deployment pipelines.
