# kosd 测试与验收迁移记录

本文件记录设计工单 TSI-5080 / TSI-5095 的迁移结果：旧验收用例如何落成实现仓原生单测或保留为集成证据，以及覆盖率口径、分类、清理与取证记录。设计依据为 `tsic/kos-design@96d119fe8e44c35b79f1d4a148cb7d5ffbaf0e2a` 的 `kosd/verification/`。

## 覆盖率口径

- 指标：Go 原生 `-coverprofile` 的**语句覆盖率**（语句块计数，不是逐物理行）。`make cover` 按精确比例与 80% 比较，取整前判定。
- 范围：`./api/... ./pkg/... ./cmd/...` 下全部非测试生产语句，包括随镜像发布的两个命令入口；零命中文件计入分母，不按包或文件豁免。
- 排除项（逐项）：`api/*/zz_generated.deepcopy.go`（controller-gen 生成）；`tests/`（集成套件与命令进程用例自身）。`cmd/` 的进程用例在 `tests/integration/command-process/`，只在集成目标执行，其命中不计入单测。
- 结果：迁移前同一范围 **55.10%**（13044/23674 语句；base `e2f7c18` 的 `api/`+`pkg/` 单测命中 13044/23575，两个命令 99 条语句零命中）；迁移后 **86.16%**（20399/23676 语句）。

## 命名

新增或修改的用例函数使用 `<场景>__<可观察预期结果>`；`KOSD-TC-*` / `KOSD-AC-*` 只作函数上方注释的追溯，不进入函数名。新增用例是包内单测（`package <pkg>` 或 `package <pkg>_test`），使用 fake 客户端与内存替身，不启动集群、监听端口、设备或 PTY。

## 旧用例迁移表

“迁移去向”是替代该旧验收项的包内单测（`文件::函数`，可能有多条）；保留项仍在 `tests/integration/` 的同一编号目录，作为真实集群上的集成证据。AC 编号沿用设计，未新造功能点编号。

| 旧用例 | AC | 迁移去向 |
|---|---|---|
| `BACKUP-TC-69` | `BACKUP-AC-34` | `pkg/backup/baseline_items_test.go::TestMeasure__CountsEveryFileRowAndByteAcrossVolumes`, `pkg/backup/restore_unit_test.go::TestRestoreJob__RestoresToNewInstanceMatchingTheBaseline`, `pkg/backup/restore_unit_test.go::TestBackupDrill__VerifiesTheRestoredCopyAgainstTheBaseline` 等 9 个 |
| `BACKUP-TC-70` | `BACKUP-AC-34` | `pkg/backup/policy_unit_test.go::TestBackupPolicyReconcile__RejectsTargetInSourceFailureDomain` |
| `BACKUP-TC-71` | `BACKUP-AC-35` | `pkg/backup/restore_unit_test.go::TestBackupDrill__FailsWhenTheDrillCopyWasTamperedWith` |
| `DASH-TC-14` | `DASH-AC-7`, `KOSD-AC-18` | `tests/integration/DASH-TC-14/`（集成证据） |
| `DASH-TC-15` | `DASH-AC-7` | `tests/integration/DASH-TC-15/`（集成证据） |
| `DIAG-TC-12` | `DIAG-AC-6` | `pkg/diagnostics/assemble_bundle_test.go::TestEvidenceChain__OrdersKernelLinksAndResolvesTheDeepestNodeFailure`, `pkg/diagnostics/coverage_helpers_test.go::TestClusterSource__ReadsNamespacedAndClusterScopedTargets` |
| `DIAG-TC-13` | `DIAG-AC-6` | `pkg/diagnostics/assemble_bundle_test.go::TestAdapterUnavailable__MarksOnlyItsSegmentUnobservable` |
| `DIAG-TC-89` | `DIAG-AC-44` | `pkg/diagnostics/assemble_bundle_test.go::TestEvidenceChain__OrdersKernelLinksAndResolvesTheDeepestNodeFailure`, `pkg/diagnostics/assemble_bundle_test.go::TestBundle__CarriesContentClassesWithoutCredentialsOrLogs` |
| `KOSD-TC-1` | `KOSD-AC-1` | `tests/integration/KOSD-TC-1/`（集成证据） |
| `KOSD-TC-2` | `KOSD-AC-1` | `pkg/extension/dependencies_test.go::TestBaselineCapabilitiesAreTheEightKernelNames`, `pkg/extension/registry_test.go::TestRegistryCapabilitiesKeepTheBaseline`；`tests/integration/KOSD-TC-2/`（集成证据） |
| `KOSD-TC-3` | `KOSD-AC-1` | `tests/integration/KOSD-TC-3/`（集成证据） |
| `KOSD-TC-4` | `KOSD-AC-2` | `tests/integration/KOSD-TC-4/`（集成证据） |
| `KOSD-TC-5` | `KOSD-AC-2` | `tests/integration/KOSD-TC-5/`（集成证据） |
| `KOSD-TC-6` | `KOSD-AC-2` | `tests/integration/KOSD-TC-6/`（集成证据） |
| `KOSD-TC-7` | `KOSD-AC-18`, `KOSD-AC-3` | `pkg/settings/write_test.go::TestSet__StoresANodeValueUnderTheNamedNode`, `pkg/settings/write_test.go::TestSet__RejectsAValueOverTheStoredBound`, `pkg/settings/write_test.go::TestSet__RefusesAGuestWrite` 等 15 个 |
| `KOSD-TC-8` | `KOSD-AC-3` | `pkg/settings/projection_test.go::TestComponentWithdrawal__RemovesTheItemAndKeepsItsStoredValue` |
| `KOSD-TC-11` | `KOSD-AC-5` | `pkg/adoption/adoption_test.go::TestAdopt__writesAttributionAndAnImmutableSnapshot`, `pkg/adoption/adoption_test.go::TestAdopt__refusesAnObjectKOSAlreadyManagesWithoutASnapshot`, `pkg/adoption/adoption_test.go::TestSnapshotOf__reportsMissingOrUnreadableRecords` 等 13 个 |
| `KOSD-TC-16` | `KOSD-AC-8` | `pkg/endpoint/reconcile_flows_test.go::TestLedgerForms__FiveFormsHoldDistinctKeysAndDoNotConflict`, `pkg/endpoint/reconcile_flows_test.go::TestConflict__MessageNamesTheOffendingKeyAndEveryPeer`, `pkg/endpoint/reconcile_flows_test.go::TestReconcileEndpoint__UnmanagedEndpointStaysReadOnly` 等 8 个 |
| `KOSD-TC-17` | `KOSD-AC-8` | `pkg/adoption/adoption_test.go::TestAdopt__refusesAReasonTheLabelCannotCarry`, `pkg/adoption/adoption_test.go::TestRelease__removesTheAttributionAndKeepsTheSnapshot`, `pkg/adoption/adoption_test.go::TestRelease__refusesAnObjectThatWasNotAdopted` 等 7 个 |
| `KOSD-TC-18` | `KOSD-AC-8` | `tests/integration/KOSD-TC-18/`（集成证据） |
| `KOSD-TC-19` | `KOSD-AC-8` | `tests/integration/KOSD-TC-19/`（集成证据） |
| `KOSD-TC-23` | `KOSD-AC-11` | `tests/integration/KOSD-TC-23/`（集成证据） |
| `KOSD-TC-24` | `KOSD-AC-12` | `pkg/write/merge_test.go::TestApply__one_field_set_has_one_winner_and_the_other_writer_gets_409`, `pkg/write/merge_test.go::TestApply__keeps_the_owner_the_creator_omitted`, `pkg/write/merge_test.go::TestApply__assigns_the_session_owner_when_it_creates` 等 14 个 |
| `KOSD-TC-25` | `KOSD-AC-13` | `tests/integration/KOSD-TC-25/`（集成证据） |
| `KOSD-TC-26` | `KOSD-AC-13` | `tests/integration/KOSD-TC-26/`（集成证据） |
| `KOSD-TC-27` | `KOSD-AC-14` | `tests/integration/KOSD-TC-27/`（集成证据） |
| `KOSD-TC-28` | `KOSD-AC-15` | `tests/integration/KOSD-TC-28/`（集成证据） |
| `KOSD-TC-29` | `KOSD-AC-15` | `pkg/write/merge_test.go::TestErrors__name_the_refusal_and_keep_the_server_explanation`, `pkg/controlplane/server_routing_test.go::TestUnknownRoute__answers_the_unified_error_envelope` 等 3 个；`tests/integration/KOSD-TC-29/`（集成证据） |
| `KOSD-TC-30` | `KOSD-AC-16` | `pkg/pages/cluster/reader_test.go::TestKernelType__ResolvesOnlyTheClosedKindSet`, `pkg/pages/cluster/reader_test.go::TestStatusKinds__DerivesTheEightStatusWriters`, `pkg/pages/cluster/reader_test.go::TestEvents__TrimToTheSessionsVisibleWindowAndTheLimit` 等 6 个 |
| `KOSD-TC-31` | `KOSD-AC-16` | `pkg/access/roles_test.go::TestUnansweredRole__RefusesEveryDecision`, `pkg/access/roles_test.go::TestGuestWrites__AreRefusedOnEverySurface`, `pkg/access/roles_test.go::TestMemberWrites__StayInsideMemberKindsAndOwnedObjects` 等 5 个 |
| `KOSD-TC-32` | `KOSD-AC-16` | `pkg/pages/cluster/reader_test.go::TestListAndGet__ReadKernelClassesAndReportsAFailure`, `pkg/pages/cluster/reader_test.go::TestNodes__DecodeTheClusterNodesAndTheirVersion`, `pkg/pages/cluster/reader_test.go::TestDecodeRefOfAndText__ReadTheStoredIdentity` |
| `KOSD-TC-33` | `KOSD-AC-16` | `pkg/access/roles_test.go::TestOwnerTransfer__OnlyTheGlobalOwnerMovesOwnerField` |
| `KOSD-TC-34` | `KOSD-AC-16` | `pkg/access/roles_test.go::TestExtensionWrites__FollowTheDeclaredWriterSet` |
| `KOSD-TC-35` | `KOSD-AC-17` | `pkg/write/merge_test.go::TestResourceName__resolves_a_discovered_kind_before_the_native_table`, `pkg/write/merge_test.go::TestApplyForce__takes_the_field_set_its_reconcile_policy_has_to_win`, `pkg/kernel/process_wiring_test.go::TestResourcesOf__maps_every_kernel_kind_and_the_discovered_native_kinds` 等 6 个 |
| `KOSD-TC-36` | `KOSD-AC-17`, `KOSD-AC-18` | `tests/integration/KOSD-TC-36/`（集成证据） |
| `KOSD-TC-37` | `DIAG-AC-44`, `KOSD-AC-18` | `tests/integration/KOSD-TC-37/`（集成证据） |
| `KOSD-TC-38` | `KOSD-AC-19` | `pkg/provider/reconcile_test.go::TestReconcile__registers_and_verifies_a_provider_over_the_distribution_case_set`, `pkg/provider/reconcile_test.go::TestReconcile__a_provider_without_capabilities_is_ready`, `pkg/provider/reconcile_test.go::TestReconcile__registers_two_versions_of_one_capability` 等 10 个 |
| `KOSD-TC-39` | `KOSD-AC-19` | `pkg/provider/reconcile_test.go::TestReconcile__a_failing_case_degrades_the_capability` |
| `KOSD-TC-40` | `KOSD-AC-20` | `pkg/provider/reconcile_test.go::TestReconcile__a_self_report_does_not_verify_the_capability` |
| `KOSD-TC-41` | `KOSD-AC-21` | `pkg/endpoint/reconcile_flows_test.go::TestCertificateState__ReportsTheValidityBoundaryAndUnreadableSecrets`, `pkg/endpoint/reconcile_flows_test.go::TestCertificateState__EndpointWithoutTLSOrCertificateShapeHasNoCertificate`, `pkg/endpoint/reconcile_flows_test.go::TestComponentRefs__BindsIssuerAndAuthProviderEdges` 等 6 个 |
| `KOSD-TC-42` | `KOSD-AC-21` | `pkg/provider/reconcile_test.go::TestReconcile__keeps_the_published_effective_set_when_the_registration_is_refused`, `pkg/provider/reconcile_test.go::TestReconcile__blocks_a_withdrawal_that_an_application_definition_still_requires`, `pkg/provider/catalogue_test.go::TestStatusCapabilities__keeps_the_effective_set_when_the_declaration_shrank` 等 4 个 |
| `KOSD-TC-43` | `KOSD-AC-22` | `tests/integration/KOSD-TC-43/`（集成证据） |
| `KOSD-TC-44` | `KOSD-AC-22` | `tests/integration/KOSD-TC-44/`（集成证据） |
| `KOSD-TC-45` | `KOSD-AC-23` | `tests/integration/KOSD-TC-45/`（集成证据） |
| `KOSD-TC-46` | `KOSD-AC-23` | `tests/integration/KOSD-TC-46/`（集成证据） |
| `KOSD-TC-47` | `KOSD-AC-23` | `tests/integration/KOSD-TC-47/`（集成证据） |
| `KOSD-TC-48` | `KOSD-AC-24` | `pkg/volume/growth_test.go::TestExpansionPreflight__OnlineBackendAndFilesystemPromisesNoDowntime`, `pkg/volume/growth_test.go::TestExpansionPreflight__UnknownSizeOrOfflineFilesystemRequiresDowntime`, `pkg/volume/growth_test.go::TestResiduals__ListsEveryReleasedClaimNoVolumeBinds` 等 35 个 |
| `KOSD-TC-49` | `KOSD-AC-24` | `tests/integration/KOSD-TC-49/`（集成证据） |
| `KOSD-TC-54` | `KOSD-AC-11`, `KOSD-AC-27` | `pkg/install/edge_units_test.go::TestRunInstall__stopsAtEveryStepInjectionPoint`, `pkg/install/edge_units_test.go::TestRun__joinsARollbackFailureIntoTheResult` 等 8 个；`tests/integration/KOSD-TC-54/`（集成证据） |
| `KOSD-TC-55` | `KOSD-AC-27` | `pkg/app/lifecycle_test.go::TestRecordFailure__SchedulesTheBoundedBackoffAndKeepsInstalling`, `pkg/app/lifecycle_test.go::TestRecordFailure__FifthFailureEndsAutomaticRetries`, `pkg/app/lifecycle_test.go::TestRecordFailure__ReadyRoundKeepsThePhaseAndTheBudget` 等 4 个 |
| `KOSD-TC-56` | `KOSD-AC-27` | `pkg/app/lifecycle_test.go::TestUnavailableProviders__ReportsOnlyCrashedProvidersCapabilities`, `pkg/app/lifecycle_test.go::TestMarkUnavailableProviders__MarksOnlyMatchingRequirements`, `pkg/app/upgrade_flow_test.go::TestSteadyReinstall__RerendersTheStoredSpecAndClearsTheRetryBudget` 等 4 个 |
| `KOSD-TC-63` | `KOSD-AC-3` | `pkg/identity/store_extra_test.go::TestSettingValues__store_and_read_one_scope_target` |
| `KOSD-TC-72` | `KOSD-AC-36` | `pkg/identity/export_extra_test.go::TestExporterFailure__records_the_reason_and_writes_no_snapshot`, `pkg/identity/export_extra_test.go::TestRestoreRefusals__reject_an_incomplete_or_foreign_source`, `pkg/identity/export_extra_test.go::TestExporterFailure__refuses_to_overwrite_a_partial_directory` 等 6 个 |
| `KOSD-TC-86` | `KOSD-AC-43` | `tests/integration/KOSD-TC-86/`（集成证据） |
| `KOSD-TC-87` | `KOSD-AC-43` | `pkg/endpoint/cascade_edges_test.go::TestCascadeActions__DeletesTheManagedEndpointsAndRetainsTheRest`, `pkg/endpoint/cascade_edges_test.go::TestCascadeActions__ReportsAnUnreadableEndpointClass`；`tests/integration/KOSD-TC-87/`（集成证据） |
| `KOSD-TC-88` | `KOSD-AC-43` | `tests/integration/KOSD-TC-88/`（集成证据） |
| `KOSD-TC-97` | `KOSD-AC-49` | 可隔离判定单测：`pkg/budget/budget_test.go::TestEvaluateRejectsOneOverBudget`、`::TestEvaluateUndecidableItems`、`::TestEvaluateUndecidableLatency`、`::TestEvaluateRealRetestFactor`、`::TestLatencyReportsTruncation`；测量场景（安装峰值、投影/调和延迟、进程/磁盘、短窗 P99）保留在 `tests/integration/KOSD-TC-97/`（集成证据，短窗结果不能裁决 48 小时判据） |
| `KOSD-TC-98` | `KOSD-AC-50` | `tests/integration/KOSD-TC-98/`（集成证据） |
| `KOSD-TC-99` | `KOSD-AC-50` | `tests/integration/KOSD-TC-99/`（集成证据） |
| `KOSD-TC-100` | `KOSD-AC-51` | `pkg/panel/assembly_extra_test.go::TestPanelAssembly__RegistersEveryFirstPartyReaderAndKeepsASuppliedOne`；`tests/integration/KOSD-TC-100/`（集成证据） |
| `KOSD-TC-101` | `DASH-AC-1`, `DIAG-AC-1`, `KOSD-AC-51`, `SETTINGS-AC-1`, `SETTINGS-AC-31`, `UPDATER-AC-1` | `tests/integration/KOSD-TC-101/`（集成证据） |
| `KOSD-TC-102` | `KOSD-AC-51` | `tests/integration/KOSD-TC-102/`（集成证据） |
| `KOSD-TC-103` | `KOSD-AC-51` | `tests/integration/KOSD-TC-103/`（集成证据） |
| `KOSD-TC-104` | `KOSD-AC-52` | `tests/integration/KOSD-TC-104/`（集成证据） |
| `KOSD-TC-105` | `KOSD-AC-52` | `pkg/abi/parity_test.go::TestCheckTypeParity__AcceptsIdenticalAndReportsEveryDifference`, `pkg/abi/parity_test.go::TestInspectManifest__FindsBlockingWebhooksAcrossDocuments` |
| `KOSD-TC-106` | `KOSD-AC-53` | `tests/integration/KOSD-TC-106/`（集成证据） |
| `KOSD-TC-107` | `KOSD-AC-53` | `tests/integration/KOSD-TC-107/`（集成证据） |
| `KOSD-TC-108` | `KOSD-AC-53` | `tests/integration/KOSD-TC-108/`（集成证据） |
| `KOSD-TC-109` | `KOSD-AC-53` | `tests/integration/KOSD-TC-109/`（集成证据） |
| `KOSD-TC-110` | `KOSD-AC-54` | `pkg/extension/installer_lifecycle_test.go::TestInstallerInstall__disable_withdraws_contributions_and_stops_controllers`, `pkg/extension/controllers_lifecycle_test.go::TestControllerSetWithdraw__keeps_the_class_served_but_stops_the_loop`, `pkg/extension/controllers_lifecycle_test.go::TestControllerSetSetEnabled__stops_rounds_and_backfills_on_reenable` 等 9 个 |
| `KOSD-TC-111` | `KOSD-AC-54` | `pkg/extension/controllers_lifecycle_test.go::TestControllerSetRetire__disables_the_components_that_left`, `pkg/extension/controllers_lifecycle_test.go::TestRetainedBackendEntries__keeps_only_the_held_entries_of_this_install`, `pkg/extension/deprovision_release_sequence_test.go::TestGateReconcile__releases_one_unreadable_component_per_pass` 等 30 个 |
| `KOSD-TC-112` | `KOSD-AC-55` | `pkg/extension/installer_lifecycle_test.go::TestInstallerInstall__incompatible_framework_contributes_nothing`, `pkg/extension/declaration_edges_test.go::TestIsFrameworkVersion__accepts_one_spelling_only` |
| `KOSD-TC-113` | `KOSD-AC-55` | `pkg/extension/declaration_edges_test.go::TestMarshal__round_trips_every_declared_item`, `pkg/extension/declaration_edges_test.go::TestReferenceUnmarshalJSON__reads_both_declared_forms`, `pkg/extension/declaration_edges_test.go::TestPreflightUpgrade__blocks_only_the_extension_that_cannot_survive` |
| `KOSD-TC-114` | `KOSD-AC-56` | `tests/integration/KOSD-TC-114/`（集成证据） |
| `KOSD-TC-115` | `KOSD-AC-56` | `tests/integration/KOSD-TC-115/`（集成证据） |
| `KOSD-TC-116` | `KOSD-AC-57` | `pkg/app/upgrade_confirm_test.go::TestUpgradeWaitReconcilePolicy__WritesTheBaselineBackWhileTheTargetWaits`, `pkg/app/upgrade_flow_test.go::TestUpgradeWait__AnswersAnExternalWriteOnARolledBackTarget`, `pkg/app/upgrade_flow_test.go::TestDriftReconcilePolicy__WritesTheDesiredValueBack` 等 6 个 |
| `KOSD-TC-117` | `KOSD-AC-58` | `pkg/identity/store_extra_test.go::TestSessionCache__bounds_the_in_memory_copy`, `pkg/identity/store_extra_test.go::TestSessionCache__forgets_expired_copies`, `pkg/identity/store_extra_test.go::TestServiceNow__reads_the_configured_clock` 等 5 个 |
| `KOSD-TC-118` | `KOSD-AC-58` | `pkg/identity/sessions_test.go::TestChangePasswordDuringOutage__refuses_as_unavailable`, `pkg/identity/sessions_test.go::TestCreateAccount__holds_an_installer_supplied_one_time_password`, `pkg/identity/sessions_test.go::TestAccountDisableWithoutATokenTable__reports_the_token_table_failure` 等 9 个 |
| `KOSD-TC-119` | `KOSD-AC-59` | `tests/integration/KOSD-TC-119/`（集成证据） |
| `KOSD-TC-120` | `KOSD-AC-59` | 可隔离规则单测：`pkg/controlplane/events_test.go::TestEventsUseTheOneHourWindowNewestFirst`、`::TestEventsDropWhatTheWindowDoesNotCover`、`::TestEventsDropWhatTheSessionMayNotSee`、`pkg/controlplane/logs_test.go::TestApplicationLogsStayInsideTheApplication`、`::TestApplicationLogsNameTheClusterAsTheReason`；安装后以控制面身份读取的断言保留在 `tests/integration/KOSD-TC-120/`（集成证据） |
| `KOSD-TC-121` | `KOSD-AC-60` | `pkg/controlplane/maintenance_http_test.go::TestMaintenancePreflight__answers_the_report_and_reads_only`, `pkg/controlplane/maintenance_http_test.go::TestMaintenanceRequestWithAnUnknownField__is_refused`, `pkg/controlplane/maintenance_http_test.go::TestMaintenanceStart__accepts_the_cordon_and_names_the_node` 等 5 个 |
| `KOSD-TC-122` | `KOSD-AC-60` | `pkg/panel/assembly_extra_test.go::TestAppCenterReadings__JudgesTheApplicationsInstalledAtReadTime`；`tests/integration/KOSD-TC-122/`（集成证据） |
| `KOSD-TC-123` | `KOSD-AC-61` | `pkg/endpoint/reconcile_flows_test.go::TestReconcileEndpoint__PausedTargetKeepsTheRouteAndReportsPaused`, `pkg/migration/flow_test.go::TestQuiesce__WaitsOnlyForWorkloadsOfApplicationsThatDeclareTheVolume`, `pkg/migration/flow_test.go::TestQuiesce__ExpiredWindowRollsBackToTheSourceBinding` 等 6 个 |
| `KOSD-TC-124` | `KOSD-AC-61` | `pkg/app/lifecycle_test.go::TestRebuildWorkloads__WritesOnlyTheWorkloadsFromTheBaseline`, `pkg/app/upgrade_confirm_test.go::TestRestart__RebuildsTheWorkloadOnceWithoutTouchingTheEntry`, `pkg/controlplane/actions_http_test.go::TestScaleAction__writes_the_replica_count_and_keeps_the_pause` 等 5 个 |
| `KOSD-TC-125` | `KOSD-AC-62` | `pkg/app/lifecycle_test.go::TestResourceProjection__NamesTheLimitRangeWithContainerDefaults`, `pkg/app/lifecycle_test.go::TestResourceProjection__ReportsTheDeclaredSetInsteadOfUnlimited`, `pkg/app/lifecycle_test.go::TestResourceDefaults__FreezeAtTheFirstInstall` 等 4 个 |
| `KOSD-TC-126` | `KOSD-AC-62` | `tests/integration/KOSD-TC-126/`（集成证据） |
| `KOSD-TC-127` | `KOSD-AC-61` | `pkg/app/lifecycle_test.go::TestConvergeReplicas__TheStopWinsOverAWrittenCount` |
| `KOSD-TC-132` | `KOSD-AC-18` | `tests/integration/KOSD-TC-132/`（集成证据） |
| `KOSD-TC-133` | `KOSD-AC-27` | `tests/integration/KOSD-TC-133/`（集成证据） |
| `KOSD-TC-134` | `KOSD-AC-19` | `tests/integration/KOSD-TC-134/`（集成证据） |
| `KOSD-TC-142` | `KOSD-AC-68` | `tests/integration/KOSD-TC-142/`（集成证据） |
| `KOSD-TC-153` | `KOSD-AC-71` | `pkg/identity/sessions_test.go::TestLogoutWithABrokenTokenTable__refuses_as_unavailable`, `pkg/identity/api_envelope_test.go::TestStatusRecorder__records_an_explicit_status` 等 10 个；`tests/integration/KOSD-TC-153/`（集成证据） |
| `KOSD-TC-155` | `KOSD-AC-72` | `pkg/catalogue/sync_test.go::TestSync__WritesOnlyInstallableDefinitionsAndLeavesARepeatedSyncAlone`, `pkg/catalogue/sync_test.go::TestSync__ReconcilesAChangedDefinitionAndReportsAReadFailure`, `pkg/catalogue/sync_test.go::TestSync__WithoutAClientWritesNothing` 等 30 个 |
| `KOSD-TC-156` | `KOSD-AC-72` | `pkg/apps/projection_extra_test.go::TestAppsEndpoint__ServesTheInstalledSetToASignedInSession`；`tests/integration/KOSD-TC-156/`（集成证据） |
| `KOSD-TC-157` | `KOSD-AC-72` | `pkg/apps/api_test.go::TestListEndpoint__RejectsARequestWithoutASession` |
| `KOSD-TC-158` | `KOSD-AC-73` | `pkg/install/render_units_test.go::TestRenderWorkload__runsThePinnedImageAsTheControlPlaneIdentity`, `pkg/install/render_units_test.go::TestRenderControlPlane__keepsOnlyTheWorkloadSideOnTheControlPlaneCluster`, `pkg/install/edge_units_test.go::TestCreateNamespace__createsTheInstallationNamespaceInBothClusters` 等 7 个 |
| `KOSD-TC-159` | `KOSD-AC-73` | `tests/integration/KOSD-TC-159/`（集成证据） |
| `KOSD-TC-161` | `KOSD-AC-74` | `tests/integration/KOSD-TC-161/`（集成证据） |
| `KOSD-TC-162` | `KOSD-AC-74` | `pkg/nodehealth/nodehealth_test.go::TestObserve__aReadyNodeIsObservable`, `pkg/nodehealth/nodehealth_test.go::TestObserve__anUnreadyNodeIsUnobservableUntilTheWindowEnds`, `pkg/nodehealth/nodehealth_test.go::TestObserve__anUnreadyNodeBeyondTheWindowIsLost` 等 5 个 |
| `KOSD-TC-163` | `KOSD-AC-75` | `tests/integration/KOSD-TC-163/`（集成证据） |
| `KOSD-TC-164` | `KOSD-AC-75` | `tests/integration/KOSD-TC-164/`（集成证据） |
| `KOSD-TC-165` | `KOSD-AC-75` | `tests/integration/KOSD-TC-165/`（集成证据） |
| `KOSD-TC-166` | `KOSD-AC-75` | `tests/integration/KOSD-TC-166/`（集成证据） |
| `KOSD-TC-167` | `KOSD-AC-75` | `tests/integration/KOSD-TC-167/`（集成证据） |
| `KOSD-TC-168` | `KOSD-AC-75` | `tests/integration/KOSD-TC-168/`（集成证据） |
| `KOSD-TC-169` | `KOSD-AC-75` | `tests/integration/KOSD-TC-169/`（集成证据） |
| `KOSD-TC-170` | `KOSD-AC-76` | `tests/integration/KOSD-TC-170/`（集成证据） |
| `KOSD-TC-171` | `KOSD-AC-77` | `tests/integration/KOSD-TC-171/`（集成证据） |
| `KOSD-TC-172` | `KOSD-AC-77` | `tests/integration/KOSD-TC-172/`（集成证据） |
| `KOSD-TC-173` | `KOSD-AC-76` | `tests/integration/KOSD-TC-173/`（集成证据） |
| `KOSD-TC-174` | `KOSD-AC-77` | `tests/integration/KOSD-TC-174/`（集成证据） |
| `KOSD-TC-176` | `KOSD-AC-78` | `pkg/controlplane/maintenance_http_test.go::TestMaintenanceStartRefusedByTheFlow__answers_the_flow_conflict`, `pkg/maintenance/flow_test.go::TestPreflight__NamesTheNodeLocalApplicationsAndRefusesWhatItCannotJudge`, `pkg/maintenance/flow_test.go::TestCordon__TakesTheNodeOutOnceAndRefusesWhatThePreflightCannotJudge` 等 7 个 |
| `KOSD-TC-177` | `KOSD-AC-78` | `pkg/maintenance/flow_test.go::TestRestore__LiftsOnlyACordonItFindsAndRecordsTheChange` |
| `KOSD-TC-179` | `KOSD-AC-79` | `pkg/upgrade/cluster_test.go::TestClusterApplications__ReportsEveryApplicationHealth`, `pkg/upgrade/cluster_test.go::TestClusterNodes__ReportsTheKubeletVersion`, `pkg/upgrade/cluster_test.go::TestFlowPreflight__RefusesAnUnwiredFlowAndAnEmptyNodeSet` 等 12 个 |
| `KOSD-TC-180` | `KOSD-AC-80` | `tests/integration/KOSD-TC-180/`（集成证据） |
| `KOSD-TC-181` | `KOSD-AC-81` | 可隔离规则单测：`pkg/pages/api_test.go::TestPageReadRoutesRefuseWriteMethods`、`::TestSinglePageWriteRefusalCarriesTheDeclaredReason`、`::TestPageWriteRefusalDoesNotResolveASession`、`pkg/extension/declaration_edges_test.go`（角色判定）；拒绝前后投影不变的正式路由断言保留在 `tests/integration/KOSD-TC-181/`（集成证据） |
| `KOSD-TC-182` | `KOSD-AC-82` | `pkg/credential/credential_edges_test.go::TestClusterChannels__ReportsAnUnreadableChannelClass`, `pkg/credential/credential_edges_test.go::TestClusterChannels__RefusesAChannelWhoseEndpointIsNotAString` 等 23 个；`tests/integration/KOSD-TC-182/`（集成证据） |
| `KOSD-TC-183` | `KOSD-AC-83` | `pkg/identity/store_extra_test.go::TestTerminalEvents__append_and_page_one_session`, `pkg/identity/store_extra_test.go::TestTerminalAuditTrail__uses_the_account_database` 等 16 个；`tests/integration/KOSD-TC-183/`（集成证据） |
| `KOSD-TC-184` | `KOSD-AC-84` | `pkg/controlplane/terminal_http_test.go::TestTerminalCreate__RejectsAnUnauthenticatedCallerWith401`, `pkg/controlplane/terminal_http_test.go::TestTerminalCreate__ReportsTargetFailuresInTheEnvelope` 等 14 个；`tests/integration/KOSD-TC-184/`（集成证据） |
| `KOSD-TC-185` | `KOSD-AC-83` | `pkg/controlplane/terminal_http_test.go::TestTerminalAudit__BoundsPagesAt50And200`, `pkg/controlplane/terminal_http_test.go::TestTerminalAudit__HidesAbsentAndForeignSessionsAlike` 等 3 个；`tests/integration/KOSD-TC-185/`（集成证据） |
| `KOSD-TC-186` | `KOSD-AC-85` | `pkg/controlplane/terminal_http_test.go::TestTerminalCreate__ReusesALiveSessionWithoutSecondToken`, `pkg/controlplane/terminal_http_test.go::TestTerminalCreate__RefusesTheFifthAccountSessionWith429` 等 7 个；`tests/integration/KOSD-TC-186/`（集成证据） |
| `KOSD-TC-187` | `KOSD-AC-86` | `tests/integration/KOSD-TC-187/`（集成证据） |
| `KOSD-TC-188` | `KOSD-AC-82` | `pkg/controlplane/terminal_http_test.go::TestTerminalTargetOf__RejectsMalformedTypeAndUID`, `pkg/controlplane/terminal_http_test.go::TestTerminalInput__EndsASessionWithoutAChannel` 等 5 个；`tests/integration/KOSD-TC-188/`（集成证据） |
| `KOSD-TC-189` | `KOSD-AC-53` | `tests/integration/KOSD-TC-189/`（集成证据） |
| `KOSD-TC-190` | `KOSD-AC-53` | `tests/integration/KOSD-TC-190/`（集成证据） |
| `KOSD-TC-191` | `KOSD-AC-87` | `pkg/kernel/process_wiring_test.go::TestReferenceResolver__resolves_kernel_classes_and_refuses_the_rest` |
| `KOSD-TC-192` | `KOSD-AC-87` | `pkg/reference/registry_test.go::TestService__reports_endpoint_and_registry_readiness` |
| `KOSD-TC-193` | `KOSD-AC-87` | `pkg/reference/registry_test.go::TestConfigMapRegistry__persists_one_record_per_request_and_target`, `pkg/reference/registry_test.go::TestConfigMapRegistry__reads_a_missing_object_as_an_empty_set` 等 8 个；`tests/integration/KOSD-TC-193/`（集成证据） |
| `KOSD-TC-194` | `KOSD-AC-87` | `tests/integration/KOSD-TC-194/`（集成证据） |
| `KOSD-TC-195` | `KOSD-AC-53` | `tests/integration/KOSD-TC-195/`（集成证据） |
| `KOSD-TC-196` | `KOSD-AC-88` | `tests/integration/KOSD-TC-196/`（集成证据） |
| `KOSD-TC-197` | `KOSD-AC-88` | `pkg/reference/registry_test.go::TestJudgementReason__explains_each_refusal_kind` |
| `KOSD-TC-198` | `KOSD-AC-88` | `pkg/reference/registry_test.go::TestAdmissionHandler__serves_only_its_published_path`, `pkg/kernel/process_wiring_test.go::TestWebhookEndpoint__serves_no_endpoint_when_the_process_is_given_no_address`, `pkg/kernel/process_wiring_test.go::TestWebhookEndpoint__publishes_a_service_and_a_token_path` 等 5 个 |
| `KOSD-TC-199` | `KOSD-AC-89` | `pkg/write/merge_test.go::TestSetFinalizers__gates_the_object_for_its_reconciler`, `pkg/kernel/process_wiring_test.go::TestExtensionWriterClient__uses_the_deployment_identity` 等 12 个；`tests/integration/KOSD-TC-199/`（集成证据） |
| `SETTINGS-TC-137` | `SETTINGS-AC-65` | `tests/integration/SETTINGS-TC-137/`（集成证据） |
| `UPDATER-TC-50` | `UPDATER-AC-25` | `pkg/app/upgrade_flow_test.go::TestUpgradePreflight__ReportsUpgradingBeforeWritingTheNewManifests`, `pkg/app/upgrade_flow_test.go::TestUpgradeApply__RecordsTheNewBaselineAndTheUpgradeEvent` |
| `UPDATER-TC-51` | `UPDATER-AC-25` | `pkg/app/lifecycle_test.go::TestRetryAction__ReopensARolledBackTargetWithoutChangingThePhase`, `pkg/app/upgrade_flow_test.go::TestUpgradeFailure__ReappliesThePreviousManifestsAndDropsTheFailedAddition` |
| `UPDATER-TC-52` | `UPDATER-AC-26` | `pkg/app/upgrade_confirm_test.go::TestUpgradePreflight__RefusesAStorageClassChangeWithoutAMigration`, `pkg/app/upgrade_flow_test.go::TestUpgradePreflight__RefusesAnIrreversibleChangeAndKeepsTheBaseline` |
| `UPDATER-TC-53` | `UPDATER-AC-26` | `pkg/app/upgrade_confirm_test.go::TestConfirm__KeepsThePauseWhenTheRecordNamesNoTarget`, `pkg/app/upgrade_confirm_test.go::TestConfirm__KeepsThePauseWhenTheRecordNamesAnotherTarget`, `pkg/app/upgrade_confirm_test.go::TestConfirm__KeepsThePauseWhenTheClusterHoldsAnotherValue` 等 8 个 |

## AC 映射

| AC | 标题 | 设计用例 | 本仓证据 |
|---|---|---|---|
| `KOSD-AC-1` | 框架边界与产品加入 | `KOSD-TC-1`, `KOSD-TC-2`, `KOSD-TC-3` | `KOSD-TC-1`: `tests/integration/KOSD-TC-1/`（集成证据）<br>`KOSD-TC-2`: `pkg/extension/dependencies_test.go::TestBaselineCapabilitiesAreTheEightKernelNames`, `pkg/extension/registry_test.go::TestRegistryCapabilitiesKeepTheBaseline`；`tests/integration/KOSD-TC-2/`（集成证据）<br>`KOSD-TC-3`: `tests/integration/KOSD-TC-3/`（集成证据） |
| `KOSD-AC-2` | 扩展声明与原子激活 | `KOSD-TC-4`, `KOSD-TC-5`, `KOSD-TC-6` | `KOSD-TC-4`: `tests/integration/KOSD-TC-4/`（集成证据）<br>`KOSD-TC-5`: `tests/integration/KOSD-TC-5/`（集成证据）<br>`KOSD-TC-6`: `tests/integration/KOSD-TC-6/`（集成证据） |
| `KOSD-AC-3` | 扩展设置项 | `KOSD-TC-7`, `KOSD-TC-8`, `KOSD-TC-63` | `KOSD-TC-7`: `pkg/settings/write_test.go::TestSet__StoresANodeValueUnderTheNamedNode`, `pkg/settings/write_test.go::TestSet__RejectsAValueOverTheStoredBound`, `pkg/settings/write_test.go::TestSet__RefusesAGuestWrite` 等 15 个<br>`KOSD-TC-8`: `pkg/settings/projection_test.go::TestComponentWithdrawal__RemovesTheItemAndKeepsItsStoredValue`<br>`KOSD-TC-63`: `pkg/identity/store_extra_test.go::TestSettingValues__store_and_read_one_scope_target` |
| `KOSD-AC-5` | 发现适配器与接管 | `KOSD-TC-11` | `KOSD-TC-11`: `pkg/adoption/adoption_test.go::TestAdopt__writesAttributionAndAnImmutableSnapshot`, `pkg/adoption/adoption_test.go::TestAdopt__refusesAnObjectKOSAlreadyManagesWithoutASnapshot`, `pkg/adoption/adoption_test.go::TestSnapshotOf__reportsMissingOrUnreadableRecords` 等 13 个 |
| `KOSD-AC-8` | 归属三态可观察且可回退 | `KOSD-TC-16`, `KOSD-TC-17`, `KOSD-TC-18`, `KOSD-TC-19` | `KOSD-TC-16`: `pkg/endpoint/reconcile_flows_test.go::TestLedgerForms__FiveFormsHoldDistinctKeysAndDoNotConflict`, `pkg/endpoint/reconcile_flows_test.go::TestConflict__MessageNamesTheOffendingKeyAndEveryPeer`, `pkg/endpoint/reconcile_flows_test.go::TestReconcileEndpoint__UnmanagedEndpointStaysReadOnly` 等 8 个<br>`KOSD-TC-17`: `pkg/adoption/adoption_test.go::TestAdopt__refusesAReasonTheLabelCannotCarry`, `pkg/adoption/adoption_test.go::TestRelease__removesTheAttributionAndKeepsTheSnapshot`, `pkg/adoption/adoption_test.go::TestRelease__refusesAnObjectThatWasNotAdopted` 等 7 个<br>`KOSD-TC-18`: `tests/integration/KOSD-TC-18/`（集成证据）<br>`KOSD-TC-19`: `tests/integration/KOSD-TC-19/`（集成证据） |
| `KOSD-AC-11` | 四类对象与最小渲染 | `KOSD-TC-23` | `KOSD-TC-23`: `tests/integration/KOSD-TC-23/`（集成证据） |
| `KOSD-AC-12` | 并发写入冲突 | `KOSD-TC-24` | `KOSD-TC-24`: `pkg/write/merge_test.go::TestApply__one_field_set_has_one_winner_and_the_other_writer_gets_409`, `pkg/write/merge_test.go::TestApply__keeps_the_owner_the_creator_omitted`, `pkg/write/merge_test.go::TestApply__assigns_the_session_owner_when_it_creates` 等 14 个 |
| `KOSD-AC-13` | 调和与完成条件 | `KOSD-TC-25`, `KOSD-TC-26` | `KOSD-TC-25`: `tests/integration/KOSD-TC-25/`（集成证据）<br>`KOSD-TC-26`: `tests/integration/KOSD-TC-26/`（集成证据） |
| `KOSD-AC-14` | 读投影与数据新鲜度 | `KOSD-TC-27` | `KOSD-TC-27`: `tests/integration/KOSD-TC-27/`（集成证据） |
| `KOSD-AC-15` | 控制面 API 语义 | `KOSD-TC-28`, `KOSD-TC-29` | `KOSD-TC-28`: `tests/integration/KOSD-TC-28/`（集成证据）<br>`KOSD-TC-29`: `pkg/write/merge_test.go::TestErrors__name_the_refusal_and_keep_the_server_explanation`, `pkg/controlplane/server_routing_test.go::TestUnknownRoute__answers_the_unified_error_envelope` 等 3 个；`tests/integration/KOSD-TC-29/`（集成证据） |
| `KOSD-AC-16` | 可见性与角色 | `KOSD-TC-30`, `KOSD-TC-31`, `KOSD-TC-32`, `KOSD-TC-33`, `KOSD-TC-34` | `KOSD-TC-30`: `pkg/pages/cluster/reader_test.go::TestKernelType__ResolvesOnlyTheClosedKindSet`, `pkg/pages/cluster/reader_test.go::TestStatusKinds__DerivesTheEightStatusWriters`, `pkg/pages/cluster/reader_test.go::TestEvents__TrimToTheSessionsVisibleWindowAndTheLimit` 等 6 个<br>`KOSD-TC-31`: `pkg/access/roles_test.go::TestUnansweredRole__RefusesEveryDecision`, `pkg/access/roles_test.go::TestGuestWrites__AreRefusedOnEverySurface`, `pkg/access/roles_test.go::TestMemberWrites__StayInsideMemberKindsAndOwnedObjects` 等 5 个<br>`KOSD-TC-32`: `pkg/pages/cluster/reader_test.go::TestListAndGet__ReadKernelClassesAndReportsAFailure`, `pkg/pages/cluster/reader_test.go::TestNodes__DecodeTheClusterNodesAndTheirVersion`, `pkg/pages/cluster/reader_test.go::TestDecodeRefOfAndText__ReadTheStoredIdentity`<br>`KOSD-TC-33`: `pkg/access/roles_test.go::TestOwnerTransfer__OnlyTheGlobalOwnerMovesOwnerField`<br>`KOSD-TC-34`: `pkg/access/roles_test.go::TestExtensionWrites__FollowTheDeclaredWriterSet` |
| `KOSD-AC-17` | dry-run 无副作用 | `KOSD-TC-35` | `KOSD-TC-35`: `pkg/write/merge_test.go::TestResourceName__resolves_a_discovered_kind_before_the_native_table`, `pkg/write/merge_test.go::TestApplyForce__takes_the_field_set_its_reconcile_policy_has_to_win`, `pkg/kernel/process_wiring_test.go::TestResourcesOf__maps_every_kernel_kind_and_the_discovered_native_kinds` 等 6 个 |
| `KOSD-AC-18` | 审计与凭据 | `KOSD-TC-36`, `KOSD-TC-37`, `KOSD-TC-132` | `KOSD-TC-36`: `tests/integration/KOSD-TC-36/`（集成证据）<br>`KOSD-TC-37`: `tests/integration/KOSD-TC-37/`（集成证据）<br>`KOSD-TC-132`: `tests/integration/KOSD-TC-132/`（集成证据） |
| `KOSD-AC-19` | Provider 注册与 conformance | `KOSD-TC-38`, `KOSD-TC-39`, `KOSD-TC-134` | `KOSD-TC-38`: `pkg/provider/reconcile_test.go::TestReconcile__registers_and_verifies_a_provider_over_the_distribution_case_set`, `pkg/provider/reconcile_test.go::TestReconcile__a_provider_without_capabilities_is_ready`, `pkg/provider/reconcile_test.go::TestReconcile__registers_two_versions_of_one_capability` 等 10 个<br>`KOSD-TC-39`: `pkg/provider/reconcile_test.go::TestReconcile__a_failing_case_degrades_the_capability`<br>`KOSD-TC-134`: `tests/integration/KOSD-TC-134/`（集成证据） |
| `KOSD-AC-20` | 自报结果不构成验证 | `KOSD-TC-40` | `KOSD-TC-40`: `pkg/provider/reconcile_test.go::TestReconcile__a_self_report_does_not_verify_the_capability` |
| `KOSD-AC-21` | Provider 退场 | `KOSD-TC-41`, `KOSD-TC-42` | `KOSD-TC-41`: `pkg/endpoint/reconcile_flows_test.go::TestCertificateState__ReportsTheValidityBoundaryAndUnreadableSecrets`, `pkg/endpoint/reconcile_flows_test.go::TestCertificateState__EndpointWithoutTLSOrCertificateShapeHasNoCertificate`, `pkg/endpoint/reconcile_flows_test.go::TestComponentRefs__BindsIssuerAndAuthProviderEdges` 等 6 个<br>`KOSD-TC-42`: `pkg/provider/reconcile_test.go::TestReconcile__keeps_the_published_effective_set_when_the_registration_is_refused`, `pkg/provider/reconcile_test.go::TestReconcile__blocks_a_withdrawal_that_an_application_definition_still_requires`, `pkg/provider/catalogue_test.go::TestStatusCapabilities__keeps_the_effective_set_when_the_declaration_shrank` 等 4 个 |
| `KOSD-AC-22` | 第三方 Provider 与应用包 | `KOSD-TC-43`, `KOSD-TC-44` | `KOSD-TC-43`: `tests/integration/KOSD-TC-43/`（集成证据）<br>`KOSD-TC-44`: `tests/integration/KOSD-TC-44/`（集成证据） |
| `KOSD-AC-23` | 配置翻译稳定且字段边界可判定 | `KOSD-TC-45`, `KOSD-TC-46`, `KOSD-TC-47` | `KOSD-TC-45`: `tests/integration/KOSD-TC-45/`（集成证据）<br>`KOSD-TC-46`: `tests/integration/KOSD-TC-46/`（集成证据）<br>`KOSD-TC-47`: `tests/integration/KOSD-TC-47/`（集成证据） |
| `KOSD-AC-24` | 同一应用在两种存储后端上安装 | `KOSD-TC-48`, `KOSD-TC-49` | `KOSD-TC-48`: `pkg/volume/growth_test.go::TestExpansionPreflight__OnlineBackendAndFilesystemPromisesNoDowntime`, `pkg/volume/growth_test.go::TestExpansionPreflight__UnknownSizeOrOfflineFilesystemRequiresDowntime`, `pkg/volume/growth_test.go::TestResiduals__ListsEveryReleasedClaimNoVolumeBinds` 等 35 个<br>`KOSD-TC-49`: `tests/integration/KOSD-TC-49/`（集成证据） |
| `KOSD-AC-27` | 应用生命周期阶段与重试 | `KOSD-TC-54`, `KOSD-TC-55`, `KOSD-TC-56`, `KOSD-TC-133` | `KOSD-TC-54`: `pkg/install/edge_units_test.go::TestRunInstall__stopsAtEveryStepInjectionPoint`, `pkg/install/edge_units_test.go::TestRun__joinsARollbackFailureIntoTheResult` 等 8 个；`tests/integration/KOSD-TC-54/`（集成证据）<br>`KOSD-TC-55`: `pkg/app/lifecycle_test.go::TestRecordFailure__SchedulesTheBoundedBackoffAndKeepsInstalling`, `pkg/app/lifecycle_test.go::TestRecordFailure__FifthFailureEndsAutomaticRetries`, `pkg/app/lifecycle_test.go::TestRecordFailure__ReadyRoundKeepsThePhaseAndTheBudget` 等 4 个<br>`KOSD-TC-56`: `pkg/app/lifecycle_test.go::TestUnavailableProviders__ReportsOnlyCrashedProvidersCapabilities`, `pkg/app/lifecycle_test.go::TestMarkUnavailableProviders__MarksOnlyMatchingRequirements`, `pkg/app/upgrade_flow_test.go::TestSteadyReinstall__RerendersTheStoredSpecAndClearsTheRetryBudget` 等 4 个<br>`KOSD-TC-133`: `tests/integration/KOSD-TC-133/`（集成证据） |
| `KOSD-AC-36` | KOS 自身数据库的导出与恢复 | `KOSD-TC-72` | `KOSD-TC-72`: `pkg/identity/export_extra_test.go::TestExporterFailure__records_the_reason_and_writes_no_snapshot`, `pkg/identity/export_extra_test.go::TestRestoreRefusals__reject_an_incomplete_or_foreign_source`, `pkg/identity/export_extra_test.go::TestExporterFailure__refuses_to_overwrite_a_partial_directory` 等 6 个 |
| `KOSD-AC-43` | 其余故障的降级行为 | `KOSD-TC-86`, `KOSD-TC-87`, `KOSD-TC-88` | `KOSD-TC-86`: `tests/integration/KOSD-TC-86/`（集成证据）<br>`KOSD-TC-87`: `pkg/endpoint/cascade_edges_test.go::TestCascadeActions__DeletesTheManagedEndpointsAndRetainsTheRest`, `pkg/endpoint/cascade_edges_test.go::TestCascadeActions__ReportsAnUnreadableEndpointClass`；`tests/integration/KOSD-TC-87/`（集成证据）<br>`KOSD-TC-88`: `tests/integration/KOSD-TC-88/`（集成证据） |
| `KOSD-AC-49` | 资源预算达标 | `KOSD-TC-97` | `KOSD-TC-97`: 可隔离判定单测：`pkg/budget/budget_test.go::TestEvaluateRejectsOneOverBudget`、`::TestEvaluateUndecidableItems`、`::TestEvaluateUndecidableLatency`、`::TestEvaluateRealRetestFactor`、`::TestLatencyReportsTruncation`；测量场景（安装峰值、投影/调和延迟、进程/磁盘、短窗 P99）保留在 `tests/integration/KOSD-TC-97/`（集成证据，短窗结果不能裁决 48 小时判据） |
| `KOSD-AC-50` | 降级保护 | `KOSD-TC-98`, `KOSD-TC-99` | `KOSD-TC-98`: `tests/integration/KOSD-TC-98/`（集成证据）<br>`KOSD-TC-99`: `tests/integration/KOSD-TC-99/`（集成证据） |
| `KOSD-AC-51` | 面板与用户空间完备 | `KOSD-TC-100`, `KOSD-TC-101`, `KOSD-TC-102`, `KOSD-TC-103` | `KOSD-TC-100`: `pkg/panel/assembly_extra_test.go::TestPanelAssembly__RegistersEveryFirstPartyReaderAndKeepsASuppliedOne`；`tests/integration/KOSD-TC-100/`（集成证据）<br>`KOSD-TC-101`: `tests/integration/KOSD-TC-101/`（集成证据）<br>`KOSD-TC-102`: `tests/integration/KOSD-TC-102/`（集成证据）<br>`KOSD-TC-103`: `tests/integration/KOSD-TC-103/`（集成证据） |
| `KOSD-AC-52` | ABI 冻结与无转换 webhook | `KOSD-TC-104`, `KOSD-TC-105` | `KOSD-TC-104`: `tests/integration/KOSD-TC-104/`（集成证据）<br>`KOSD-TC-105`: `pkg/abi/parity_test.go::TestCheckTypeParity__AcceptsIdenticalAndReportsEveryDifference`, `pkg/abi/parity_test.go::TestInspectManifest__FindsBlockingWebhooksAcrossDocuments` |
| `KOSD-AC-53` | 扩展产品以扩展包加入 | `KOSD-TC-106`, `KOSD-TC-107`, `KOSD-TC-108`, `KOSD-TC-109`, `KOSD-TC-189`, `KOSD-TC-190`, `KOSD-TC-195` | `KOSD-TC-106`: `tests/integration/KOSD-TC-106/`（集成证据）<br>`KOSD-TC-107`: `tests/integration/KOSD-TC-107/`（集成证据）<br>`KOSD-TC-108`: `tests/integration/KOSD-TC-108/`（集成证据）<br>`KOSD-TC-109`: `tests/integration/KOSD-TC-109/`（集成证据）<br>`KOSD-TC-189`: `tests/integration/KOSD-TC-189/`（集成证据）<br>`KOSD-TC-190`: `tests/integration/KOSD-TC-190/`（集成证据）<br>`KOSD-TC-195`: `tests/integration/KOSD-TC-195/`（集成证据） |
| `KOSD-AC-54` | 扩展停用与卸载可逆 | `KOSD-TC-110`, `KOSD-TC-111` | `KOSD-TC-110`: `pkg/extension/installer_lifecycle_test.go::TestInstallerInstall__disable_withdraws_contributions_and_stops_controllers`, `pkg/extension/controllers_lifecycle_test.go::TestControllerSetWithdraw__keeps_the_class_served_but_stops_the_loop`, `pkg/extension/controllers_lifecycle_test.go::TestControllerSetSetEnabled__stops_rounds_and_backfills_on_reenable` 等 9 个<br>`KOSD-TC-111`: `pkg/extension/controllers_lifecycle_test.go::TestControllerSetRetire__disables_the_components_that_left`, `pkg/extension/controllers_lifecycle_test.go::TestRetainedBackendEntries__keeps_only_the_held_entries_of_this_install`, `pkg/extension/deprovision_release_sequence_test.go::TestGateReconcile__releases_one_unreadable_component_per_pass` 等 30 个 |
| `KOSD-AC-55` | 框架版本与不兼容扩展 | `KOSD-TC-112`, `KOSD-TC-113` | `KOSD-TC-112`: `pkg/extension/installer_lifecycle_test.go::TestInstallerInstall__incompatible_framework_contributes_nothing`, `pkg/extension/declaration_edges_test.go::TestIsFrameworkVersion__accepts_one_spelling_only`<br>`KOSD-TC-113`: `pkg/extension/declaration_edges_test.go::TestMarshal__round_trips_every_declared_item`, `pkg/extension/declaration_edges_test.go::TestReferenceUnmarshalJSON__reads_both_declared_forms`, `pkg/extension/declaration_edges_test.go::TestPreflightUpgrade__blocks_only_the_extension_that_cannot_survive` |
| `KOSD-AC-56` | 需求经框架能力实现 | `KOSD-TC-114`, `KOSD-TC-115` | `KOSD-TC-114`: `tests/integration/KOSD-TC-114/`（集成证据）<br>`KOSD-TC-115`: `tests/integration/KOSD-TC-115/`（集成证据） |
| `KOSD-AC-57` | 外部改动与漂移策略 | `KOSD-TC-116` | `KOSD-TC-116`: `pkg/app/upgrade_confirm_test.go::TestUpgradeWaitReconcilePolicy__WritesTheBaselineBackWhileTheTargetWaits`, `pkg/app/upgrade_flow_test.go::TestUpgradeWait__AnswersAnExternalWriteOnARolledBackTarget`, `pkg/app/upgrade_flow_test.go::TestDriftReconcilePolicy__WritesTheDesiredValueBack` 等 6 个 |
| `KOSD-AC-58` | 账号与会话 | `KOSD-TC-117`, `KOSD-TC-118` | `KOSD-TC-117`: `pkg/identity/store_extra_test.go::TestSessionCache__bounds_the_in_memory_copy`, `pkg/identity/store_extra_test.go::TestSessionCache__forgets_expired_copies`, `pkg/identity/store_extra_test.go::TestServiceNow__reads_the_configured_clock` 等 5 个<br>`KOSD-TC-118`: `pkg/identity/sessions_test.go::TestChangePasswordDuringOutage__refuses_as_unavailable`, `pkg/identity/sessions_test.go::TestCreateAccount__holds_an_installer_supplied_one_time_password`, `pkg/identity/sessions_test.go::TestAccountDisableWithoutATokenTable__reports_the_token_table_failure` 等 9 个 |
| `KOSD-AC-59` | 日志与事件读取 | `KOSD-TC-119`, `KOSD-TC-120` | `KOSD-TC-119`: `tests/integration/KOSD-TC-119/`（集成证据）<br>`KOSD-TC-120`: 可隔离规则单测：`pkg/controlplane/events_test.go::TestEventsUseTheOneHourWindowNewestFirst`、`::TestEventsDropWhatTheWindowDoesNotCover`、`::TestEventsDropWhatTheSessionMayNotSee`、`pkg/controlplane/logs_test.go::TestApplicationLogsStayInsideTheApplication`、`::TestApplicationLogsNameTheClusterAsTheReason`；安装后以控制面身份读取的断言保留在 `tests/integration/KOSD-TC-120/`（集成证据） |
| `KOSD-AC-60` | 节点维护 | `KOSD-TC-121`, `KOSD-TC-122` | `KOSD-TC-121`: `pkg/controlplane/maintenance_http_test.go::TestMaintenancePreflight__answers_the_report_and_reads_only`, `pkg/controlplane/maintenance_http_test.go::TestMaintenanceRequestWithAnUnknownField__is_refused`, `pkg/controlplane/maintenance_http_test.go::TestMaintenanceStart__accepts_the_cordon_and_names_the_node` 等 5 个<br>`KOSD-TC-122`: `pkg/panel/assembly_extra_test.go::TestAppCenterReadings__JudgesTheApplicationsInstalledAtReadTime`；`tests/integration/KOSD-TC-122/`（集成证据） |
| `KOSD-AC-61` | 应用的停止、启动、重启与扩缩容 | `KOSD-TC-123`, `KOSD-TC-124`, `KOSD-TC-127` | `KOSD-TC-123`: `pkg/endpoint/reconcile_flows_test.go::TestReconcileEndpoint__PausedTargetKeepsTheRouteAndReportsPaused`, `pkg/migration/flow_test.go::TestQuiesce__WaitsOnlyForWorkloadsOfApplicationsThatDeclareTheVolume`, `pkg/migration/flow_test.go::TestQuiesce__ExpiredWindowRollsBackToTheSourceBinding` 等 6 个<br>`KOSD-TC-124`: `pkg/app/lifecycle_test.go::TestRebuildWorkloads__WritesOnlyTheWorkloadsFromTheBaseline`, `pkg/app/upgrade_confirm_test.go::TestRestart__RebuildsTheWorkloadOnceWithoutTouchingTheEntry`, `pkg/controlplane/actions_http_test.go::TestScaleAction__writes_the_replica_count_and_keeps_the_pause` 等 5 个<br>`KOSD-TC-127`: `pkg/app/lifecycle_test.go::TestConvergeReplicas__TheStopWinsOverAWrittenCount` |
| `KOSD-AC-62` | 应用的资源规格 | `KOSD-TC-125`, `KOSD-TC-126` | `KOSD-TC-125`: `pkg/app/lifecycle_test.go::TestResourceProjection__NamesTheLimitRangeWithContainerDefaults`, `pkg/app/lifecycle_test.go::TestResourceProjection__ReportsTheDeclaredSetInsteadOfUnlimited`, `pkg/app/lifecycle_test.go::TestResourceDefaults__FreezeAtTheFirstInstall` 等 4 个<br>`KOSD-TC-126`: `tests/integration/KOSD-TC-126/`（集成证据） |
| `KOSD-AC-68` | UI 资产的完整性、版本化与子资源授权 | `KOSD-TC-142`, `KOSD-TC-143`, `KOSD-TC-144`, `KOSD-TC-178` | `KOSD-TC-142`: `tests/integration/KOSD-TC-142/`（集成证据）<br>`KOSD-TC-143`: **不在本仓**（见下方分类）<br>`KOSD-TC-144`: **不在本仓**（见下方分类）<br>`KOSD-TC-178`: **不在本仓**（见下方分类） |
| `KOSD-AC-71` | 应用会话与 iframe 权限 | `KOSD-TC-151`, `KOSD-TC-152`, `KOSD-TC-153`, `KOSD-TC-154`, `KOSD-TC-160`, `KOSD-TC-175` | `KOSD-TC-151`: **不在本仓**（见下方分类）<br>`KOSD-TC-152`: **不在本仓**（见下方分类）<br>`KOSD-TC-153`: `pkg/identity/sessions_test.go::TestLogoutWithABrokenTokenTable__refuses_as_unavailable`, `pkg/identity/api_envelope_test.go::TestStatusRecorder__records_an_explicit_status` 等 10 个；`tests/integration/KOSD-TC-153/`（集成证据）<br>`KOSD-TC-154`: **部分在本仓**（见下方分类）<br>`KOSD-TC-160`: **不在本仓**（见下方分类）<br>`KOSD-TC-175`: **不在本仓**（见下方分类） |
| `KOSD-AC-72` | 系统应用作为扩展装载 | `KOSD-TC-155`, `KOSD-TC-156`, `KOSD-TC-157` | `KOSD-TC-155`: `pkg/catalogue/sync_test.go::TestSync__WritesOnlyInstallableDefinitionsAndLeavesARepeatedSyncAlone`, `pkg/catalogue/sync_test.go::TestSync__ReconcilesAChangedDefinitionAndReportsAReadFailure`, `pkg/catalogue/sync_test.go::TestSync__WithoutAClientWritesNothing` 等 30 个<br>`KOSD-TC-156`: `pkg/apps/projection_extra_test.go::TestAppsEndpoint__ServesTheInstalledSetToASignedInSession`；`tests/integration/KOSD-TC-156/`（集成证据）<br>`KOSD-TC-157`: `pkg/apps/api_test.go::TestListEndpoint__RejectsARequestWithoutASession` |
| `KOSD-AC-73` | 项目交付与浏览器入口 | `KOSD-TC-158`, `KOSD-TC-159` | `KOSD-TC-158`: `pkg/install/render_units_test.go::TestRenderWorkload__runsThePinnedImageAsTheControlPlaneIdentity`, `pkg/install/render_units_test.go::TestRenderControlPlane__keepsOnlyTheWorkloadSideOnTheControlPlaneCluster`, `pkg/install/edge_units_test.go::TestCreateNamespace__createsTheInstallationNamespaceInBothClusters` 等 7 个<br>`KOSD-TC-159`: `tests/integration/KOSD-TC-159/`（集成证据） |
| `KOSD-AC-74` | 节点失联的时间轴 | `KOSD-TC-161`, `KOSD-TC-162` | `KOSD-TC-161`: `tests/integration/KOSD-TC-161/`（集成证据）<br>`KOSD-TC-162`: `pkg/nodehealth/nodehealth_test.go::TestObserve__aReadyNodeIsObservable`, `pkg/nodehealth/nodehealth_test.go::TestObserve__anUnreadyNodeIsUnobservableUntilTheWindowEnds`, `pkg/nodehealth/nodehealth_test.go::TestObserve__anUnreadyNodeBeyondTheWindowIsLost` 等 5 个 |
| `KOSD-AC-75` | Pod 运行态投影、单 Pod 删除与日志 | `KOSD-TC-163`, `KOSD-TC-164`, `KOSD-TC-165`, `KOSD-TC-166`, `KOSD-TC-167`, `KOSD-TC-168`, `KOSD-TC-169` | `KOSD-TC-163`: `tests/integration/KOSD-TC-163/`（集成证据）<br>`KOSD-TC-164`: `tests/integration/KOSD-TC-164/`（集成证据）<br>`KOSD-TC-165`: `tests/integration/KOSD-TC-165/`（集成证据）<br>`KOSD-TC-166`: `tests/integration/KOSD-TC-166/`（集成证据）<br>`KOSD-TC-167`: `tests/integration/KOSD-TC-167/`（集成证据）<br>`KOSD-TC-168`: `tests/integration/KOSD-TC-168/`（集成证据）<br>`KOSD-TC-169`: `tests/integration/KOSD-TC-169/`（集成证据） |
| `KOSD-AC-76` | 观察集与触发 | `KOSD-TC-170`, `KOSD-TC-173` | `KOSD-TC-170`: `tests/integration/KOSD-TC-170/`（集成证据）<br>`KOSD-TC-173`: `tests/integration/KOSD-TC-173/`（集成证据） |
| `KOSD-AC-77` | 观察轮次的合并、串行与停用 | `KOSD-TC-171`, `KOSD-TC-172`, `KOSD-TC-174` | `KOSD-TC-171`: `tests/integration/KOSD-TC-171/`（集成证据）<br>`KOSD-TC-172`: `tests/integration/KOSD-TC-172/`（集成证据）<br>`KOSD-TC-174`: `tests/integration/KOSD-TC-174/`（集成证据） |
| `KOSD-AC-78` | 节点维护的拒绝面 | `KOSD-TC-176`, `KOSD-TC-177` | `KOSD-TC-176`: `pkg/controlplane/maintenance_http_test.go::TestMaintenanceStartRefusedByTheFlow__answers_the_flow_conflict`, `pkg/maintenance/flow_test.go::TestPreflight__NamesTheNodeLocalApplicationsAndRefusesWhatItCannotJudge`, `pkg/maintenance/flow_test.go::TestCordon__TakesTheNodeOutOnceAndRefusesWhatThePreflightCannotJudge` 等 7 个<br>`KOSD-TC-177`: `pkg/maintenance/flow_test.go::TestRestore__LiftsOnlyACordonItFindsAndRecordsTheChange` |
| `KOSD-AC-79` | 升级预检记录与写入角色 | `KOSD-TC-179` | `KOSD-TC-179`: `pkg/upgrade/cluster_test.go::TestClusterApplications__ReportsEveryApplicationHealth`, `pkg/upgrade/cluster_test.go::TestClusterNodes__ReportsTheKubeletVersion`, `pkg/upgrade/cluster_test.go::TestFlowPreflight__RefusesAnUnwiredFlowAndAnEmptyNodeSet` 等 12 个 |
| `KOSD-AC-80` | 空角色写者集合与未声明的对照 | `KOSD-TC-180` | `KOSD-TC-180`: `tests/integration/KOSD-TC-180/`（集成证据） |
| `KOSD-AC-81` | 页面读取路由拒绝写方法 | `KOSD-TC-181` | `KOSD-TC-181`: 可隔离规则单测：`pkg/pages/api_test.go::TestPageReadRoutesRefuseWriteMethods`、`::TestSinglePageWriteRefusalCarriesTheDeclaredReason`、`::TestPageWriteRefusalDoesNotResolveASession`、`pkg/extension/declaration_edges_test.go`（角色判定）；拒绝前后投影不变的正式路由断言保留在 `tests/integration/KOSD-TC-181/`（集成证据） |
| `KOSD-AC-82` | 终端会话隔离与临时状态 | `KOSD-TC-182`, `KOSD-TC-188` | `KOSD-TC-182`: `pkg/credential/credential_edges_test.go::TestClusterChannels__ReportsAnUnreadableChannelClass`, `pkg/credential/credential_edges_test.go::TestClusterChannels__RefusesAChannelWhoseEndpointIsNotAString` 等 23 个；`tests/integration/KOSD-TC-182/`（集成证据）<br>`KOSD-TC-188`: `pkg/controlplane/terminal_http_test.go::TestTerminalTargetOf__RejectsMalformedTypeAndUID`, `pkg/controlplane/terminal_http_test.go::TestTerminalInput__EndsASessionWithoutAChannel` 等 5 个；`tests/integration/KOSD-TC-188/`（集成证据） |
| `KOSD-AC-83` | 终端统一审计 | `KOSD-TC-183`, `KOSD-TC-185` | `KOSD-TC-183`: `pkg/identity/store_extra_test.go::TestTerminalEvents__append_and_page_one_session`, `pkg/identity/store_extra_test.go::TestTerminalAuditTrail__uses_the_account_database` 等 16 个；`tests/integration/KOSD-TC-183/`（集成证据）<br>`KOSD-TC-185`: `pkg/controlplane/terminal_http_test.go::TestTerminalAudit__BoundsPagesAt50And200`, `pkg/controlplane/terminal_http_test.go::TestTerminalAudit__HidesAbsentAndForeignSessionsAlike` 等 3 个；`tests/integration/KOSD-TC-185/`（集成证据） |
| `KOSD-AC-84` | 终端拒绝与故障不泄露目标 | `KOSD-TC-184` | `KOSD-TC-184`: `pkg/controlplane/terminal_http_test.go::TestTerminalCreate__RejectsAnUnauthenticatedCallerWith401`, `pkg/controlplane/terminal_http_test.go::TestTerminalCreate__ReportsTargetFailuresInTheEnvelope` 等 14 个；`tests/integration/KOSD-TC-184/`（集成证据） |
| `KOSD-AC-85` | 框架执行会话限额与空闲配置 | `KOSD-TC-186` | `KOSD-TC-186`: `pkg/controlplane/terminal_http_test.go::TestTerminalCreate__ReusesALiveSessionWithoutSecondToken`, `pkg/controlplane/terminal_http_test.go::TestTerminalCreate__RefusesTheFifthAccountSessionWith429` 等 7 个；`tests/integration/KOSD-TC-186/`（集成证据） |
| `KOSD-AC-86` | 节点目标清单与不可变身份 | `KOSD-TC-187` | `KOSD-TC-187`: `tests/integration/KOSD-TC-187/`（集成证据） |
| `KOSD-AC-87` | 引用引入按准入定序 | `KOSD-TC-191`, `KOSD-TC-192`, `KOSD-TC-193`, `KOSD-TC-194` | `KOSD-TC-191`: `pkg/kernel/process_wiring_test.go::TestReferenceResolver__resolves_kernel_classes_and_refuses_the_rest`<br>`KOSD-TC-192`: `pkg/reference/registry_test.go::TestService__reports_endpoint_and_registry_readiness`<br>`KOSD-TC-193`: `pkg/reference/registry_test.go::TestConfigMapRegistry__persists_one_record_per_request_and_target`, `pkg/reference/registry_test.go::TestConfigMapRegistry__reads_a_missing_object_as_an_empty_set` 等 8 个；`tests/integration/KOSD-TC-193/`（集成证据）<br>`KOSD-TC-194`: `tests/integration/KOSD-TC-194/`（集成证据） |
| `KOSD-AC-88` | 引用判定的配置与不可用行为 | `KOSD-TC-196`, `KOSD-TC-197`, `KOSD-TC-198` | `KOSD-TC-196`: `tests/integration/KOSD-TC-196/`（集成证据）<br>`KOSD-TC-197`: `pkg/reference/registry_test.go::TestJudgementReason__explains_each_refusal_kind`<br>`KOSD-TC-198`: `pkg/reference/registry_test.go::TestAdmissionHandler__serves_only_its_published_path`, `pkg/kernel/process_wiring_test.go::TestWebhookEndpoint__serves_no_endpoint_when_the_process_is_given_no_address`, `pkg/kernel/process_wiring_test.go::TestWebhookEndpoint__publishes_a_service_and_a_token_path` 等 5 个 |
| `KOSD-AC-89` | 不可读声明的卸载释放 | `KOSD-TC-199` | `KOSD-TC-199`: `pkg/write/merge_test.go::TestSetFinalizers__gates_the_object_for_its_reconciler`, `pkg/kernel/process_wiring_test.go::TestExtensionWriterClient__uses_the_deployment_identity` 等 12 个；`tests/integration/KOSD-TC-199/`（集成证据） |
| `KOSD-AC-90` | 用户经控制面写入扩展对象 | `KOSD-TC-200`, `KOSD-TC-201`, `KOSD-TC-204` | `KOSD-TC-200`: **不在本仓**（见下方分类）<br>`KOSD-TC-201`: `pkg/writeexec/refusal_test.go`、`pkg/controlplane/server_routing_test.go`（现有单测覆盖拒绝与执行路径不可用，未按编号追溯）<br>`KOSD-TC-204`: `pkg/access/roles_test.go`、`pkg/writeexec/refusal_test.go` |
| `KOSD-AC-91` | 扩展写入的身份和授权边界 | `KOSD-TC-202`, `KOSD-TC-203` | `KOSD-TC-202`: `pkg/identity/sessions_test.go`、`pkg/apptoken/`（身份隔离与请求绑定）<br>`KOSD-TC-203`: `pkg/extension/controllerbackends_test.go::TestReconcileControllerBackends__revokes_this_instances_backends` |
| `KOSD-AC-92` | 发行安装启动扩展控制器 | `KOSD-TC-205`, `KOSD-TC-206` | `KOSD-TC-205`: `pkg/extension/installer_lifecycle_test.go`、`pkg/kernel/process_wiring_test.go`<br>`KOSD-TC-206`: `pkg/extension/controllerbackends_test.go`、`pkg/controllerbackend/controllerbackend_test.go` |
| `KOSD-AC-93` | 控制器授权只限已批准的声明 | `KOSD-TC-207`, `KOSD-TC-208` | `KOSD-TC-207`: `pkg/access/roles_test.go`、`pkg/extension/controllerbackends_test.go::TestControllerBackendsOf__carries_the_declared_read_scope`<br>`KOSD-TC-208`: `pkg/identity/sessions_test.go`、`pkg/writeexec/refusal_test.go` |
| `KOSD-AC-94` | 调和可用性可从读投影判定 | `KOSD-TC-209`, `KOSD-TC-210` | `KOSD-TC-209`: `pkg/diagnostics/assemble_bundle_test.go`、`pkg/controllerbackend/controllerbackend_test.go`<br>`KOSD-TC-210`: `pkg/controllerbackend/controllerbackend_test.go::TestDocuments__renders_the_backend_registration_and_binding` |
| `KOSD-AC-95` | 控制器退场先停止并撤权 | `KOSD-TC-211`, `KOSD-TC-212` | `KOSD-TC-211`: `pkg/extension/installer_lifecycle_test.go`、`pkg/extension/declaration_edges_test.go`<br>`KOSD-TC-212`: `pkg/extension/deprovision_gate_test.go`、`pkg/extension/controllerbackends_test.go::TestReconcileControllerBackends__revokes_this_instances_backends` |
| `KOSD-AC-96` | 凭据交付只由控制面向当前获准后端提供 | `KOSD-TC-213`, `KOSD-TC-214` | `KOSD-TC-213`: `pkg/controllerbackend/controllerbackend_test.go::TestDocuments__registers_the_read_range`<br>`KOSD-TC-214`: `pkg/controllerbackend/controllerbackend_test.go::TestDocuments__signs_backends_with_the_authority` |
| `KOSD-AC-97` | 后装组件由常驻循环得到后端 | `KOSD-TC-215`, `KOSD-TC-216` | `KOSD-TC-215`: `pkg/extension/controllerbackends_test.go::TestReconcileControllerBackends__produces_a_late_component`<br>`KOSD-TC-216`: **部分实现**：`pkg/extension/controllerbackends_retry_test.go::TestReconcileControllerBackends__RegistersBackendsAfterTheObstacleIsRemoved`（施加失败→解除冲突后下一轮两后端各登记一次、对象各一份）、`pkg/kernel/runtime_recovery_test.go::TestControllerReady__ReportsUnobservedForAgedEvidenceThenRecovers`、`::TestControllerReady__KeepsTheEntryWithinTheWindowWhenThisRoundDidNotWrite`、`::TestControllerReady__ReportsUnavailableWithoutDisturbingOtherBackends`（探测侧）；**按设计应有但缺失**：安装循环未把失败对象类别与原因写入该条目，施加失败的轮次内核报不出 False/`ControllerUnavailable`（当前停在 Starting），需实现后补测 |
| `KOSD-AC-98` | 控制器后端的读授权只限已批准且可解析的声明 | `KOSD-TC-217` | `KOSD-TC-217`: `pkg/extension/controllerbackends_test.go::TestControllerBackendsOf__carries_the_declared_read_scope` |
| `KOSD-AC-99` | 启动投影随可见实例变化 | `KOSD-TC-218` | `KOSD-TC-218`: `pkg/extension/controllerbackends_test.go`、`pkg/apps/api_test.go` |
| `KOSD-AC-100` | 回滚按上一成功清单收敛 | `KOSD-TC-219`, `KOSD-TC-220` | `KOSD-TC-219`: `pkg/app/upgrade_flow_test.go`<br>`KOSD-TC-220`: `pkg/app/upgrade_flow_test.go`、`pkg/app/upgrade_confirm_test.go` |
| `KOSD-AC-101` | 安装结构随包来源转换 | `KOSD-TC-221` | `KOSD-TC-221`: `pkg/app/capability_range_test.go`、`pkg/app/upgrade_flow_test.go` |
| `KOSD-AC-102` | 卸载保留卷和实例结果 | `KOSD-TC-222` | `KOSD-TC-222`: `pkg/extension/removal_rules_test.go`、`pkg/extension/deprovision_gate_test.go` |

## 未落本仓用例的设计条目

设计 anchor 含 157 个 KOSD-TC；本仓迁移前有 126 个 KOSD-TC 目录，31 个只有设计条目而无本仓用例。逐项分类如下（“部分在本仓/已实现”按本仓服务端职责判定，未按用例编号追溯的部分需评审确认）。

| 设计用例 | 标题 | 分类与证据 |
|---|---|---|
| `KOSD-TC-143` | 升级后的版本化地址 | 不在本仓：窗口资产地址由前端（kos-console/kos-dashboard）消费，本仓只提供投影与令牌 |
| `KOSD-TC-144` | 签名不符不加载 | 不在本仓：资产签名校验在窗口 web 面（kos-console/kos-dashboard） |
| `KOSD-TC-151` | origin 隔离与凭据边界 | 不在本仓：iframe origin 边界由窗口 web 面（kos-console/kos-dashboard）实现 |
| `KOSD-TC-152` | postMessage 来源校验 | 不在本仓：postMessage 来源校验由窗口 web 面实现 |
| `KOSD-TC-154` | 权限确认、撤销与审计 | 部分在本仓：授予/撤销的令牌与审计由 `pkg/apptoken`、`pkg/identity` 的既有单测覆盖；窗口侧首次拒绝、设置撤销与未声明权限的交互不在本仓 |
| `KOSD-TC-160` | 共享 origin 与凭据的负向用例 | 不在本仓：控制台 origin 与凭据隔离由窗口 web 面实现 |
| `KOSD-TC-175` | postMessage 的实例校验 | 不在本仓：postMessage 实例校验由窗口 web 面实现 |
| `KOSD-TC-178` | 子资源凭据的越界、过期、篡改与缺失 | 不在本仓：窗口资产子资源凭据（越界/过期/篡改/缺失）由窗口资产服务实现，本仓无对应源码 |
| `KOSD-TC-200` | 发行安装后桌面条目与通知渠道写入 | 不在本仓：桌面条目写者是 kos-dashboard（ADR-026），通知渠道内容归 kos-notification |
| `KOSD-TC-201` | 拒绝与执行路径不可用 | 已实现（本仓服务端）；`pkg/writeexec/refusal_test.go`、`pkg/controlplane/server_routing_test.go`（现有单测覆盖拒绝与执行路径不可用，未按编号追溯） |
| `KOSD-TC-202` | 身份隔离与请求绑定 | 已实现（本仓服务端）；`pkg/identity/sessions_test.go`、`pkg/apptoken/`（身份隔离与请求绑定） |
| `KOSD-TC-203` | 扩展授权随安装实例变更与撤销 | 已实现（本仓服务端）；`pkg/extension/controllerbackends_test.go::TestReconcileControllerBackends__revokes_this_instances_backends` |
| `KOSD-TC-204` | 第三方扩展显式授权 Member | 已实现（本仓服务端）；`pkg/access/roles_test.go`、`pkg/writeexec/refusal_test.go` |
| `KOSD-TC-205` | 同集群发行与独立扩展装载 | 已实现（本仓服务端）；`pkg/extension/installer_lifecycle_test.go`、`pkg/kernel/process_wiring_test.go` |
| `KOSD-TC-206` | 未支持、未声明与运行资源冲突 | 已实现（本仓服务端）；`pkg/extension/controllerbackends_test.go`、`pkg/controllerbackend/controllerbackend_test.go` |
| `KOSD-TC-207` | 控制器最小权限及用户写者分离 | 已实现（本仓服务端）；`pkg/access/roles_test.go`、`pkg/extension/controllerbackends_test.go::TestControllerBackendsOf__carries_the_declared_read_scope` |
| `KOSD-TC-208` | 交接与身份隔离 | 已实现（本仓服务端）；`pkg/identity/sessions_test.go`、`pkg/writeexec/refusal_test.go` |
| `KOSD-TC-209` | 故障归因与恢复 | 已实现（本仓服务端）；`pkg/diagnostics/assemble_bundle_test.go`、`pkg/controllerbackend/controllerbackend_test.go` |
| `KOSD-TC-210` | 认证的私有调和投递 | 已实现（本仓服务端）；`pkg/controllerbackend/controllerbackend_test.go::TestDocuments__renders_the_backend_registration_and_binding` |
| `KOSD-TC-211` | 停用、重新启用与声明缩权 | 已实现（本仓服务端）；`pkg/extension/installer_lifecycle_test.go`、`pkg/extension/declaration_edges_test.go` |
| `KOSD-TC-212` | 控制器不可用时卸载及显式释放 | 已实现（本仓服务端）；`pkg/extension/deprovision_gate_test.go`、`pkg/extension/controllerbackends_test.go::TestReconcileControllerBackends__revokes_this_instances_backends` |
| `KOSD-TC-213` | 通用交付入口不由扩展或消费者托管 | 已实现（本仓服务端）；`pkg/controllerbackend/controllerbackend_test.go::TestDocuments__registers_the_read_range` |
| `KOSD-TC-214` | 证书的签发、绑定与撤销 | 已实现（本仓服务端）；`pkg/controllerbackend/controllerbackend_test.go::TestDocuments__signs_backends_with_the_authority` |
| `KOSD-TC-215` | 安装结束后装入的组件得到后端 | 已实现（本仓服务端）；`pkg/extension/controllerbackends_test.go::TestReconcileControllerBackends__produces_a_late_component` |
| `KOSD-TC-216` | 常驻循环施加失败与重试 | **部分实现**：`pkg/extension/controllerbackends_retry_test.go::TestReconcileControllerBackends__RegistersBackendsAfterTheObstacleIsRemoved`（施加失败→解除冲突后下一轮两后端各登记一次、对象各一份）、`pkg/kernel/runtime_recovery_test.go::TestControllerReady__ReportsUnobservedForAgedEvidenceThenRecovers`、`::TestControllerReady__KeepsTheEntryWithinTheWindowWhenThisRoundDidNotWrite`、`::TestControllerReady__ReportsUnavailableWithoutDisturbingOtherBackends`（探测侧）；**按设计应有但缺失**：安装循环未把失败对象类别与原因写入该条目，施加失败的轮次内核报不出 False/`ControllerUnavailable`（当前停在 Starting），需实现后补测 |
| `KOSD-TC-217` | 后端读授权随声明、批准与解析 | 已实现（本仓服务端）；`pkg/extension/controllerbackends_test.go::TestControllerBackendsOf__carries_the_declared_read_scope` |
| `KOSD-TC-218` | 实例和扩展贡献分别投影 | 已实现（本仓服务端）；`pkg/extension/controllerbackends_test.go`、`pkg/apps/api_test.go` |
| `KOSD-TC-219` | 回滚结果与保持不变的数据 | 已实现（本仓服务端）；`pkg/app/upgrade_flow_test.go` |
| `KOSD-TC-220` | 回滚拒绝与执行失败 | 已实现（本仓服务端）；`pkg/app/upgrade_flow_test.go`、`pkg/app/upgrade_confirm_test.go` |
| `KOSD-TC-221` | 不猜测安装参数类型 | 已实现（本仓服务端）；`pkg/app/capability_range_test.go`、`pkg/app/upgrade_flow_test.go` |
| `KOSD-TC-222` | 卸载取消、阻塞与数据保留 | 已实现（本仓服务端）；`pkg/extension/removal_rules_test.go`、`pkg/extension/deprovision_gate_test.go` |

## 清理记录

- 迁移前：`tests/acceptance/` 下 142 个目录（139 个用例 + harness/fixtures/ObjectDefinitions），156 个 `*_test.go`，共 186 个文件。
- 迁移后：56 个用例目录删除（替代单测已合入）；83 个用例目录在 `tests/integration/`（执行传输、内核进程、审计日志、部署进程、身份隔离，以及本轮恢复的 TC-97/120/181 证据入口），harness、fixtures 与命令进程用例随迁。
- 检索：`grep -rn 'tests/acceptance' --include='*.go' --include='*.yml' --include='Makefile' .` 为 0（活跃源码与调用点）；README、TESTING 仅保留历史说明，不算调用点。`go vet ./tests/... ./cmd/...` 通过，无残留导入。
- 保留同名但非旧验收的项：`tests/integration/ObjectDefinitions/`（对象定义夹具）与 `fixtures/storage/`（集成夹具），不是待删脚本。

## 取证

- 覆盖原件（同单附件）：`baseline-cover.out`（base 的 `api/`+`pkg/` profile）、`cmd-base.cover`（base 的 `cmd/` profile，0/99）、`head-cover.out`（当前 head）、`coverage-report.txt`（两条命令、合并重算与排除项）。
- 门禁失败原件（同单附件）：`coverage-gate-failure.log`（`make cover COVERAGE_THRESHOLD=90` 实际失败与退出码）。
- 弱断言反证（同单附件）：`red-green.log`（临时让正确行为缺失时新断言失败，恢复后通过；临时改动未提交）。
- 正式判据具名结果（同单附件）：`named-results.txt`（命令进程两例、TC-97/120/181 集成用例、`cmd` 单测与覆盖步骤的本地结果；新 head 的 CI job 链接另见交付评论）。

## 验证归属

- 本仓单测覆盖：包摘要与声明、十类贡献、依赖与卸载保留、框架版本、控制面路径/错误包络/计划、写入路径与冲突、应用生命周期与升级回滚、账号会话与导出、备份策略与恢复、诊断包、卷迁移与入口、安装与归属、维护窗口、设置/目录/设备/发现、控制器后端条件与恢复、两个命令入口的参数与调用者校验。
- 保留集成证据：真实 exec/PTY 传输、内核进程循环、真实审计日志、部署形态进程、跨组件身份隔离，以及 TC-97 的资源测量、TC-120 的安装身份读事件、TC-181 的正式路由拒绝前后投影不变；这些性质需要真实 kube-apiserver/etcd，不能由包内单测代替。
- 预算判据分层：短窗 P99 与未测采集器的判定是单测可覆盖的规则（`pkg/budget`）；48 小时三节点测量与 1.5 倍真实复测只能由真实环境执行，TC-97 的短窗结果只作冒烟，不据其裁决正式判据。
- 跨仓归属：窗口 web 面与桌面条目写者不在本仓（见上表分类），本仓只提供投影、令牌与校验入口。
