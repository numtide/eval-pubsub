import json
import time
import shutil

endpoint = "http://localhost:10000"

def pubsub_cli(arguments = []):
    return submitter.succeed(f"env RUST_LOG=pubsub_=trace {__pubsub_cli} " + " ".join(arguments))

def list_jobs(page, count, filter=None):
    jobs = pubsub_cli([
        '--endpoint', 'http://localhost:10000', 'list-jobs', str(page), str(count),
        *(['--filter', filter] if filter is not None else [])
    ]).strip()
    return list(map(json.loads, jobs.splitlines()))

start_all()

submitter.wait_for_unit("pubsub-submitter.service")
builder.stop_job("pubsub-builder.service")
submitter.wait_for_open_port(10000)

try:
    with subtest("flake and subflake not present of builder"):
        builder.succeed(f"nix-store --delete {__flake_path}")
        builder.succeed(f"nix-store --delete {__subflake_path}")
        builder.fail(f"test -e {__flake_path}")
        builder.fail(f"test -e {__subflake_path}")

    with subtest("serve the Nix store of the client"):
        submitter.succeed(f'systemd-run --setenv=RUST_LOG=pubsub_=trace {__pubsub_cli} --endpoint http://localhost:10000 serve')

    with subtest("client submits an eval job"):
        job_uuid_pre = pubsub_cli(['--endpoint', 'http://localhost:10000', 'submit-jobs', f'@{__submit_job}']).strip()

    with subtest("pending filter works"):
        jobs = list_jobs(0, 100, "pending")
        print(jobs)
        print(job_uuid_pre)
        assert len(jobs) == 1, f"returned {len(jobs)} instead of 1"
        assert jobs[0]["job"]["uuid"] == job_uuid_pre, f"wrong UUID, got {jobs[0]['job']['uuid']} instead of {job_uuid_pre}"

        jobs = list_jobs(0, 100, "picked")
        assert len(jobs) == 0, f"returned {len(jobs)} instead of 0"

        jobs = list_jobs(0, 100, "failure")
        assert len(jobs) == 0, f"returned {len(jobs)} instead of 0"

        jobs = list_jobs(0, 100, "success")
        assert len(jobs) == 0, f"returned {len(jobs)} instead of 0"

    builder.start_job("pubsub-builder.service")
    builder.wait_for_unit("pubsub-builder.service")

    builder_uuid = builder.wait_until_succeeds("cat /var/lib/pubsub-builder/uuid", timeout=10).strip()

    # TODO takes a bit?
    time.sleep(2)

    with subtest("builder registers and subscribes"):
        builders = pubsub_cli(['--endpoint', 'http://localhost:10000', 'list-builders', '0', '100'])
        builders = list(map(json.loads, builders.splitlines()[1:]))

        print("registered builders:")
        for builder_obj in builders:
            uuid = builder_obj["information"]["uuid"]
            active = builder_obj["active"]
            print(f"- {uuid} -> {active}")

        assert builders[0]["information"]["uuid"] == builder_uuid, "builder UUID doesn't match expected value"
        assert builders[0]["active"], "builder isn't active"

    with subtest("client submits an eval job"):
        job_uuid_post = pubsub_cli(['--endpoint', 'http://localhost:10000', 'submit-jobs', f'@{__submit_job}']).strip()

    with subtest("builder evaluates and concludes the job"):
        pubsub_cli(['--endpoint', 'http://localhost:10000', 'wait-jobs', job_uuid_post, job_uuid_pre])
        jobs = list_jobs(0, 100)
        print(jobs)
        for job in jobs:
            assert "Succeeded" in job["status"]
            assert job["job"]["uuid"] in [job_uuid_pre, job_uuid_post]
            assert job["status"]["Succeeded"]["builder_uuid"] == builder_uuid

    with subtest("job output carries evaluation results and errors"):
        output = pubsub_cli(['--endpoint', 'http://localhost:10000', 'tail-jobs', '--end', job_uuid_pre])
        print(output)
        output = list(map(lambda str: str.strip(), output.splitlines()))
        assert len(output) == 11
        assert f"evaluated evalJobs.hello: {__hello_drv_path}" in output
        assert "failed to evaluate evalJobs.broken:" in output
        assert "error: boom" in output

        output = pubsub_cli(['--endpoint', 'http://localhost:10000', 'tail-jobs', '--end', job_uuid_post])
        print(output)
        output = list(map(lambda str: str.strip(), output.splitlines()))
        assert len(output) == 11
        assert f"evaluated evalJobs.hello: {__hello_drv_path}" in output
        assert "failed to evaluate evalJobs.broken:" in output
        assert "error: boom" in output
except Exception as exc:
    with subtest("dump pubsub database for further inspection"):
        submitter.succeed("runuser -u postgres -- pg_dump pubsub-submitter -f /tmp/dump.sql ")

        submitter.copy_from_machine("/tmp/dump.sql", "postgres")
        shutil.copy(submitter.out_dir / "postgres" / "dump.sql", "dump.sql")
    raise exc
finally:
    with subtest("dump pubsub database for further inspection"):
        submitter.succeed("runuser -u postgres -- pg_dump pubsub-submitter -f /tmp/dump.sql ")

        submitter.copy_from_machine("/tmp/dump.sql", "dump.sql")
