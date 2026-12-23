# Copyright (c) 2022-2026, PostgreSQL Global Development Group
#
# PostgreSQL-side pagestore extension, frontend restore tools, and
# PostgreSQL integration/unit tests.
#
# The freestanding C page-store daemon (cpgd), CLI tools (cpgd_inspect,
# cpgd_vacuum, cpgd_import, cpgd_format_versions), standalone C tests,
# fuzzers, and posix-* format fixtures live in forks-world/cpgd and
# communicate with forkpg over the multiplexed UDS/TCP framed protocol
# (cpgd_wire.c / cpgd_client.c).

pagestore_sources = files(
  'backend_localsvc.c',
  'backend_passthrough.c',
  'cpgd_client.c',
  'cpgd_wire.c',
  'pagestore_fault.c',
  'pagestore.c',
  'pagestore_control.c',
  'pagestore_relsize_cache.c',
  'pagestore_slru.c',
  'walredo_client.c',
)

if host_system == 'windows'
  pagestore_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'pagestore',
    '--FILEDESC', 'pagestore - pluggable storage backend smgr shim',])
endif

pagestore = shared_module('pagestore',
  pagestore_sources,
  kwargs: contrib_mod_args,
)
contrib_targets += pagestore

pagestore_archive_policy_test = executable('pagestore_archive_policy_test',
  files('pagestore_archive_policy_test.c'),
  install: false,
)
test('pagestore_archive_policy', pagestore_archive_policy_test,
  suite: ['pagestore'], timeout: 30)

pagestore_archive_progress_test = executable('pagestore_archive_progress_test',
  files('pagestore_archive_progress_test.c'),
  install: false,
)
test('pagestore_archive_progress', pagestore_archive_progress_test,
  suite: ['pagestore'], timeout: 30)

pagestore_archive_progress_format_test = executable('pagestore_archive_progress_format_test',
  files('pagestore_archive_progress_format_test.c'),
  install: false,
)
test('pagestore_archive_progress_format', pagestore_archive_progress_format_test,
  suite: ['pagestore'], timeout: 30)

pagestore_materializer_marker_test = executable('pagestore_materializer_marker_test',
  files('pagestore_materializer_marker_test.c'),
  install: false,
)
test('pagestore_materializer_marker', pagestore_materializer_marker_test,
  suite: ['pagestore'], timeout: 30)

if host_system != 'windows'
  cpgd_wire_test = executable('cpgd_wire_test',
    files('cpgd_wire_test.c', 'cpgd_wire.c', 'cpgd_client.c'),
    dependencies: [thread_dep],
    install: false,
  )
  test('cpgd_wire', cpgd_wire_test,
    suite: ['pagestore'], timeout: 30)

  pagestore_relsize_cache_test = executable('pagestore_relsize_cache_test',
    files('pagestore_relsize_cache_test.c', 'pagestore_relsize_cache.c'),
    c_args: ['-DPAGESTORE_RELSIZE_CACHE_STANDALONE=1'],
    dependencies: [thread_dep],
    install: false,
  )
  test('pagestore_relsize_cache', pagestore_relsize_cache_test,
    suite: ['pagestore'], timeout: 30)
endif

# Backend-only fault tests use private copies of the real mirror drains.
pagestore_mirror_error_test = shared_module('pagestore_mirror_error_test',
  files('pagestore_control_error_test.c', 'pagestore_slru_error_test.c',
        'backend_localsvc.c', 'backend_passthrough.c',
        'cpgd_client.c', 'cpgd_wire.c',
        'pagestore_fault.c', 'pagestore_redo_base_test.c',
        'pagestore_relsize_cache.c', 'walredo_client.c'),
  c_args: ['-D_PG_init=pagestore_error_test_init'],
  kwargs: pg_test_mod_args,
)
test_install_libs += pagestore_mirror_error_test

pagestore_recovery_read_test = shared_module('pagestore_recovery_read_test',
  files('pagestore_recovery_read_test.c', 'cpgd_client.c', 'cpgd_wire.c'),
  kwargs: pg_test_mod_args,
)
test_install_libs += pagestore_recovery_read_test

install_data(
  'pagestore.control',
  'pagestore--1.0.sql',
  'pagestore--1.0--1.1.sql',
  'pagestore--1.1.sql',
  'pagestore--1.1--1.2.sql',
  'pagestore--1.2.sql',
  'pagestore--1.2--1.3.sql',
  'pagestore--1.3.sql',
  'pagestore--1.3--1.4.sql',
  'pagestore--1.4.sql',
  'pagestore--1.4--1.5.sql',
  'pagestore--1.5.sql',
  'pagestore--1.5--1.6.sql',
  'pagestore--1.6.sql',
  'pagestore--1.6--1.7.sql',
  'pagestore--1.7--1.8.sql',
  'pagestore--1.8--1.9.sql',
  'pagestore--1.9--1.10.sql',
  'pagestore--1.10--1.11.sql',
  'pagestore--1.11--1.12.sql',
  'pagestore--1.12--1.13.sql',
  'pagestore--1.13--1.14.sql',
  kwargs: contrib_data_args,
)

if host_system != 'windows'
  install_data(
    'pagestore_materializer_supervisor.py',
    install_dir: dir_bin,
    install_mode: 'rwxr-xr-x',
    rename: 'pagestore_materializer_supervisor',
  )
  install_data(
    'pagestore_branch_prepare.py',
    install_dir: dir_bin,
    install_mode: 'rwxr-xr-x',
    rename: 'pagestore_branch_prepare',
  )
  install_data(
    'pagestore_branch_fault.py',
    install_dir: dir_bin,
    install_mode: 'rw-r--r--',
  )
  install_data(
    'pagestore_materializer_lock.py',
    install_dir: dir_bin,
    install_mode: 'rw-r--r--',
  )
  install_data(
    'pagestore_artifact_schema.py',
    install_dir: dir_bin,
    install_mode: 'rwxr-xr-x',
    rename: 'pagestore_artifact_schema.py',
  )
  install_data(
    'pagestore_fault_points.def',
    install_dir: dir_bin,
    install_mode: 'r--r--r--',
  )
endif

# PG-linked frontend tools communicating with external cpgd over UDS/TCP.
pagestore_walrestore = executable('pagestore_walrestore',
  files('pagestore_walrestore.c', 'cpgd_client.c', 'cpgd_wire.c'),
  dependencies: [frontend_code],
  kwargs: default_bin_args,
)
contrib_targets += pagestore_walrestore

pagestore_control_restore = executable('pagestore_control_restore',
  files('pagestore_control_restore.c', 'cpgd_client.c', 'cpgd_wire.c'),
  dependencies: [frontend_code],
  kwargs: default_bin_args,
)
contrib_targets += pagestore_control_restore

# Python unit & plan tests for PG-side harness, controller, supervisor, and fixtures.
pagestore_harness_python = find_program('python3')

test('pagestore_harness_plan',
  pagestore_harness_python,
  args: [files('harness/tests/test_plan.py')],
  suite: ['pagestore'],
  timeout: 30,
)
test('pagestore_release_provenance',
  pagestore_harness_python,
  args: [files('harness/test_release_provenance.py')],
  suite: ['pagestore'],
  timeout: 300,
)
test('pagestore_release_branches',
  pagestore_harness_python,
  args: [files('harness/pagestore_release_branches.py')],
  suite: ['pagestore'],
  timeout: 30,
)
if host_system != 'windows'
  test('pagestore_materializer_supervisor',
    pagestore_harness_python,
    args: [files('harness/tests/test_materializer_supervisor.py')],
    env: ['PG_MAJORVERSION=' + pg_version_major.to_string()],
    suite: ['pagestore'],
    timeout: 30,
  )
  test('pagestore_branch_prepare',
    pagestore_harness_python,
    args: [files('harness/tests/test_branch_prepare.py')],
    env: ['PG_MAJORVERSION=' + pg_version_major.to_string()],
    suite: ['pagestore'],
    timeout: 30,
  )
  test('pagestore_bootstrap_install_oracle',
    pagestore_harness_python,
    args: [files('harness/tests/test_bootstrap_install_oracle.py')],
    suite: ['pagestore'],
    timeout: 30,
  )
endif

test('pagestore_controller_format_fixture',
  pagestore_harness_python,
  args: [files('harness/pagestore_controller_fixture.py'),
         '--check', meson.current_source_dir() / 'fixtures' / 'controller-json'],
  suite: ['pagestore'],
  timeout: 60,
)

pagestore_multixact_horizon_test = executable('pagestore_multixact_horizon_test',
  files('pagestore_multixact_horizon_test.c'),
  install: false,
)
test('pagestore_multixact_horizon', pagestore_multixact_horizon_test,
  suite: ['pagestore'], timeout: 60,
)

if host_system == 'linux'
  pagestore_dl_dep = cc.find_library('dl', required: false)
  pagestore_storage_io_fault = shared_module('pagestore_storage_io_fault',
    files('endurance/storage_io_fault.c'),
    dependencies: [pagestore_dl_dep],
    name_prefix: '',
    install: false,
  )
  test('pagestore_selector_directory_sync',
    pagestore_harness_python,
    args: [files('endurance/test_selector_directory_sync.py'),
           '--library', pagestore_storage_io_fault],
    depends: [pagestore_storage_io_fault],
    suite: ['pagestore'],
    timeout: 60,
  )
  test('pagestore_storage_io_fault',
    pagestore_harness_python,
    args: [files('endurance/test_storage_io_fault.py'),
           '--library', pagestore_storage_io_fault],
    depends: [pagestore_storage_io_fault],
    suite: ['pagestore'],
    timeout: 60,
  )
endif
