# Deploy as code

Nothing here has run on Microsoft Fabric. The code builds a plan, checks the parameter file and calls the fabric-cicd functions, and the tests call a fake workspace in place of a real one. No deploy was sent.

## Files

- `workspace/parameter.yml`: the fabric-cicd parameter file, read from the root of the deploy folder. Two entries for the environments `PPE` and `PROD`:
  - `find_replace`: the all-zero workspace id in the pipeline JSON is replaced by `$workspace.$id`, which fabric-cicd resolves to the target workspace at deploy time.
  - `key_value_replace`: the pipeline parameter default `$.properties.parameters.environment.defaultValue` is set to `PPE` or `PROD`.
- `deploy/pl_ledger_daily.schedule.json`: the schedule of the pipeline, kept apart from the item folder. It is disabled.
- `src/ledgerfabric/deploy.py`: the checker, the plan and the wrapper.

The file holds no tenant id, workspace id or secret. The checker rejects an id-like replacement other than the all-zero placeholder and any replacement that contains the words secret, password or token.

## Check and dry run

`make plan` runs `python -m ledgerfabric.deploy workspace`. It checks `parameter.yml`, the schedule file and the item folders, then prints the plan for `PPE` and `PROD`. Add a second argument (`python -m ledgerfabric.deploy workspace PROD`) for one environment. It exits 1 and prints each problem when a check fails. The output for `PPE` is:

```
environment PPE
publish Lakehouse ledger
publish Notebook nb_bronze_load
publish Notebook nb_gold_build
publish Notebook nb_silver_merge
publish DataPipeline pl_ledger_daily
publish Warehouse wh_ledger
replace in pl_ledger_daily.DataPipeline: 4 hit(s) of 00000000-0000-0000-0000-000000000000 with $workspace.$id
set in pl_ledger_daily.DataPipeline: $.properties.parameters.environment.defaultValue from DEV to PPE
unpublish orphans: needs a live workspace, not run
not run: nothing is sent to Fabric
```

The publish lines are sorted by name. They do not state the order in which fabric-cicd publishes. The orphan line cannot be filled from files, because orphans are items that exist in the target workspace and not in the folder.

## Parameter checker rules

Rule names as the checker reports them: `shape`, `section`, `section_type`, `entry_type`, `missing_key`, `unknown_key`, `text`, `regex`, `replace_type`, `environment`, `value_type`, `real_id`, `secret_word`, `item_type`, `item_name`, `key_form`, `not_found`.

Limits of the checker:

- It knows only the two sections `find_replace` and `key_value_replace`. Other fabric-cicd sections count as unknown.
- `item_type` and `item_name` are required and must be one text each, and the item folder must exist.
- `is_regex` must be absent or false. `find_key` must be a plain dotted path such as `$.a.b`.
- Every replace value must exist for both `PPE` and `PROD`.
- fabric-cicd has its own validation, which this check does not copy. The check is a local guard and not a proof that fabric-cicd accepts the file.

## Preview of a text replacement

`replace_text(text, find, replace)` is the preview of one `find_replace` entry. Run twice it gives the same text when the replacement shares no character with the search text (property 6, a hypothesis test). The weaker rule "the replacement does not contain the search text" is not enough: replacing `ab` by `b` in `aab` gives `ab`, and a second run gives `b`. A test pins this example. A replacement that contains the search text, such as `a` to `aa`, grows on every run.

## Wrapper around fabric-cicd

`deploy(api, root, environment, workspace_id, credential, remove_orphans=False)` checks everything first and makes no call when a check fails. Then it builds `FabricWorkspace` with `repository_directory`, `item_type_in_scope`, `environment`, `workspace_id` and `token_credential`, calls `publish_all_items`, and calls `unpublish_all_orphan_items` only when `remove_orphans` is true, after the publish. The credential comes from the caller. The module reads no environment variable and stores nothing.

fabric-cicd is pinned at 1.4.0 in the extra `deploy` and in the dev extra, and `real_api()` imports it inside one function. The tests run the wrapper against a fake workspace that records its calls. One test compares the argument names the wrapper uses with the signatures of the installed fabric-cicd. Neither the wrapper nor the CLI deploys anything: the CLI has no deploy command.

## Schedule file

The format of `deploy/pl_ledger_daily.schedule.json` is not confirmed. The fields (`jobType`, `enabled`, a daily `configuration` with `times`, `startDateTime`, `endDateTime` and `localTimeZoneId`) are written without a sample from Fabric: no export and no API response was compared. The checker tests only our own rules: a known pipeline, `jobType` `Pipeline`, a boolean `enabled`, the type `Daily`, valid `HH:MM` times and a start before the end. The rule names are `shape`, `unknown_key`, `item`, `job_type`, `enabled`, `type`, `zone`, `window` and `times`. Creating the schedule through the API is not coded.

## Deployment pipelines (portal and API, not coded)

Fabric deployment pipelines are a different tool from fabric-cicd. As described on the Learn page https://learn.microsoft.com/en-us/fabric/cicd/deployment-pipelines/intro-to-deployment-pipelines, a pipeline has stages such as development, test and production, and a workspace is assigned to each stage. Content moves from one stage to the next in the portal or through the deployment pipelines REST API, and deployment rules change items such as data source or parameter values per stage. These are portal and API steps with no definition file that could be kept in Git, so this repo describes them and does not code them. The Learn page marks some item types, including the Warehouse in Git, as preview, and the details may change.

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
