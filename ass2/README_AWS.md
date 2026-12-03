# AWS multi-instance deployment guide (advanced MapReduce)

This guide deploys the advanced MapReduce implementation on separate EC2 instances:

- 1 coordinator
- 3 workers
- private IPv4 addresses for all internal RPC traffic
- no shared filesystem between workers
- final output written by the coordinator

All commands below are typed manually in the AWS web terminal. No helper scripts are used.

---

## 1. Architecture

| Node | Role | Listening port | Address used by peers |
|---|---|---:|---|
| coordinator | task scheduling, state persistence, final output | 1234 | `<COORDINATOR_PRIVATE_IP>:1234` |
| worker 1 | map / reduce worker and file server | 1235 | `<W1_PRIVATE_IP>:1235` |
| worker 2 | map / reduce worker and file server | 1235 | `<W2_PRIVATE_IP>:1235` |
| worker 3 | map / reduce worker and file server | 1235 | `<W3_PRIVATE_IP>:1235` |

Communication:

- Workers call `Coordinator.GetTask`, `ReportTask`, `ReportProgress`, `SubmitOutput` on port **1234**.
- Reduce workers call `Worker.Fetch` on other workers on port **1235**.
- Intermediate map files live in each worker's local `/work` directory.
- The coordinator writes `mr-out-*` into `/data/mr/output` after `SubmitOutput`.

Example private IPs used during the demo:

```text
coordinator: 172.31.44.159
worker 1:    172.31.23.224
worker 2:    172.31.24.5
worker 3:    172.31.30.105
```

Replace the placeholders in this guide with your actual private IPs.

### Why private IPs are used

Private IPs such as `172.31.x.x` are internal VPC addresses. All four instances are in the same VPC, so they can reach each other directly through the AWS internal network.

Using private IPs for MapReduce RPC has several benefits:

- The traffic stays inside AWS; it does not go through the public Internet.
- It is faster and does not depend on an Internet Gateway or NAT.
- The security group rule `source = sg-...` refers to instances in the same security group. Matching is based on private IP membership, so internal RPC should use private IPs.
- Ports 1234 and 1235 do not need to be exposed to `0.0.0.0/0`.

The public IPv4 address is only used by the EC2 Instance Connect web terminal from your Mac. MapReduce traffic should never use it.

Do not use `localhost` or `127.0.0.1` in `-coordinator` or `-address`. Those names refer to the container itself, not to another EC2 instance.

---

## 2. Prerequisites

### EC2 instances

Launch 4 EC2 instances with:

| Setting | Value |
|---|---|
| AMI | Amazon Linux 2023 |
| Instance type | `t3.medium` or larger |
| VPC / Subnet | Same VPC; different availability zones are fine |
| Public IPv4 | Enabled, needed for EC2 Instance Connect web terminal |
| Key pair | Proceed without key pair |
| Security group | Same security group for all 4 instances |

The default user is `ec2-user`.

### IAM permissions for your AWS console user

To use the browser terminal, your IAM identity needs:

```text
ec2-instance-connect:SendSSHPublicKey
ec2:DescribeInstances
```

An administrator account usually already has these permissions.

### S3 bucket

Create an S3 bucket in the same region as the EC2 instances.

Attach an IAM role with `AmazonS3FullAccess` to all 4 instances:

```text
EC2 -> Instances -> select instance -> Actions -> Security -> Modify IAM role
```

This is only needed to copy the final results back to your Mac.

---

## 3. Security group rules

### Inbound rules

| Type | Port | Source type | Source | Purpose |
|---|---:|---|---|---|
| SSH | 22 | Custom | `18.206.107.24/29` or the EC2 Instance Connect prefix list for your region | web terminal |
| Custom TCP | 1234 | Custom | the security group ID itself, e.g. `sg-0b4b...` | worker to coordinator |
| Custom TCP | 1235 | Custom | the security group ID itself, e.g. `sg-0b4b...` | worker to worker Fetch |

For `us-east-1`, the EC2 Instance Connect source shown by the console was:

```text
18.206.107.24/29
```

If you prefer a prefix list, use:

```text
com.amazonaws.<region>.ec2-instance-connect
```

### Outbound rules

Keep the default rule:

```text
All traffic -> 0.0.0.0/0
```

Do not expose 1234 or 1235 to `0.0.0.0/0`.

---

## 4. Connect to the instances

Use the browser terminal:

```text
EC2 -> Instances -> select instance -> Connect -> EC2 Instance Connect -> Connect using public IP -> Connect
```

Open one browser tab per machine.

Check the private IP of each instance:

```bash
hostname -I
```

Record the `172.31.x.x` addresses. Always use private IPs for MapReduce RPC.

---

## 5. Install Docker and Git on all 4 instances

In each web terminal:

```bash
sudo dnf update -y
sudo dnf install -y docker git unzip awscli
sudo systemctl enable --now docker
sudo usermod -aG docker ec2-user
newgrp docker
docker version
```

---

## 6. Get the code and build the image

The repository is public:

```text
https://github.com/Molander04/lab1.git
```

On each of the 4 instances:

```bash
cd /home/ec2-user
git clone -b master https://github.com/Molander04/lab1.git
cd lab1/ass2
docker build -f Dockerfile.advanced -t mr-advanced:latest .
```

Verify:

```bash
docker images | grep mr-advanced
```

The project directory is directly `lab1/ass2`. All commands below assume:

```bash
cd /home/ec2-user/lab1/ass2
```

### Optional: build once and share the image through S3

If you do not want to build on every worker, build on the coordinator and upload the image:

```bash
docker save mr-advanced:latest | gzip > ~/mr-advanced.tar.gz
aws s3 cp ~/mr-advanced.tar.gz s3://YOUR_BUCKET/
```

On each worker:

```bash
cd /home/ec2-user
aws s3 cp s3://YOUR_BUCKET/mr-advanced.tar.gz .
docker load -i mr-advanced.tar.gz
```

Replace `YOUR_BUCKET` with the real bucket name. Do not type angle brackets.

---

## 7. Clean state before a fresh run

### Coordinator

```bash
docker rm -f coordinator 2>/dev/null || true
sudo rm -f /data/mr/state/coordinator-state.json
sudo rm -f /data/mr/output/mr-out-*
sudo mkdir -p /data/mr/state /data/mr/output
```

### Each worker

```bash
docker rm -f worker 2>/dev/null || true
sudo rm -rf /data/mr/work/*
sudo mkdir -p /data/mr/work
```

Do not use `--restart unless-stopped`. The coordinator exits with code 0 when all tasks finish. With that restart policy, Docker keeps restarting a coordinator that has already finished.

---

## 8. Start the coordinator

On the coordinator instance:

```bash
docker run -d --name coordinator \
  -p 1234:1234 \
  -v /data/mr/state:/data/state \
  -v /data/mr/output:/data/output \
  mr-advanced:latest \
  /app/coordinator \
    -listen=:1234 \
    -state=/data/state \
    -output=/data/output \
    /inputs/pg-being_ernest.txt \
    /inputs/pg-dorian_gray.txt
```

Check:

```bash
docker ps | grep coordinator
```

It should show `Up ...`.

At this point only the coordinator is running. No worker has joined yet, so `/data/mr/output` is still empty. The coordinator stays in this state and waits for workers to call `GetTask`.

After the workers start, they fetch tasks and the job runs automatically. When all map and reduce tasks finish, the coordinator exits with code 0 and remains `Exited (0)`. This is the expected success state, not a failure.

---

## 9. Start the workers

### Worker 1

```bash
docker run -d --name worker \
  -p 1235:1235 \
  -v /data/mr/work:/work \
  mr-advanced:latest \
  /app/worker \
    -coordinator=<COORDINATOR_PRIVATE_IP>:1234 \
    -listen=:1235 \
    -address=<W1_PRIVATE_IP>:1235 \
    -work=/work \
    -plugin=/app/wc.so
```

### Worker 2

```bash
docker run -d --name worker \
  -p 1235:1235 \
  -v /data/mr/work:/work \
  mr-advanced:latest \
  /app/worker \
    -coordinator=<COORDINATOR_PRIVATE_IP>:1234 \
    -listen=:1235 \
    -address=<W2_PRIVATE_IP>:1235 \
    -work=/work \
    -plugin=/app/wc.so
```

### Worker 3

```bash
docker run -d --name worker \
  -p 1235:1235 \
  -v /data/mr/work:/work \
  mr-advanced:latest \
  /app/worker \
    -coordinator=<COORDINATOR_PRIVATE_IP>:1234 \
    -listen=:1235 \
    -address=<W3_PRIVATE_IP>:1235 \
    -work=/work \
    -plugin=/app/wc.so
```

Important: `-address` must be the private IP of that specific worker. Other workers use it to call `Worker.Fetch`.

---

## 10. Verify the result

On the coordinator:

```bash
docker ps -a | grep coordinator
sudo ls -l /data/mr/output
sudo wc -l /data/mr/output/mr-out-*
sudo head -5 /data/mr/output/mr-out-0
```

Expected:

```text
10 mr-out-* files
8773 total
```

`Exited (0)` is normal. It means `Done()` became true and the coordinator finished successfully.

Workers should also exit with code 0 after they receive `ExitTask`.

---

## 11. Copy results back to your Mac

On the coordinator:

```bash
sudo chmod -R a+r /data/mr/output
aws s3 cp --recursive /data/mr/output s3://YOUR_BUCKET/output/
```

Then download the `output/` directory from the S3 console.

---

## 12. Live fault-injection demos

### Advanced requirements and what to show

There are three advanced requirements. The happy-path distributed run is the base setup, not a separate advanced requirement.

| Requirement | Scenario | What to show | Success evidence |
|---|---|---|---|
| 2.1 Distribution and worker failure | Kill a worker | A slow worker is killed while holding tasks; the remaining workers take over | Final output is still 10 files and `8773 total` |
| 2.2 Coordinator failure | Kill the coordinator | Coordinator is killed during a job, then restarted from persisted state | Final output is still correct |
| 2.3 Straggler speculation | Slow worker | A worker with `MR_SLOW=1` stalls; the coordinator copies its task to another worker | The job finishes faster than a run with `MR_NOSPEC=1` |

The basic distributed happy path should be shown once before these three scenarios, because it proves that the multi-machine deployment itself is correct.

For `MR_NOSPEC=1`, set it on the **coordinator** container, because `pickSpeculative()` runs in the coordinator.

Always reset state before each demo.

A normal worker is so fast that the whole job may finish in a few seconds. To make the demo visible, use `MR_SLOW=1` and start the workers in stages.

### Demo A: worker failure

This is the most intuitive demo.

1. Start the coordinator as in section 8.

2. Start worker 1 with a slow map stage:

```bash
docker run -d --name worker \
  -e MR_SLOW=1 \
  -p 1235:1235 \
  -v /data/mr/work:/work \
  mr-advanced:latest \
  /app/worker \
    -coordinator=<COORDINATOR_PRIVATE_IP>:1234 \
    -listen=:1235 \
    -address=<W1_PRIVATE_IP>:1235 \
    -work=/work \
    -plugin=/app/wc.so
```

`MR_SLOW=1` makes that worker sleep for 20 seconds during map, giving you time to kill it.

3. Do **not** start worker 2 and worker 3 yet. On the coordinator, show that no result exists yet:

```bash
sudo ls /data/mr/output
```

It should be empty. Point out that worker 1 is running but is currently slow.

4. Wait about 3 seconds, then kill worker 1:

```bash
docker rm -f worker
```

Point out: the only worker has now been killed while holding map tasks.

5. Only now start worker 2 and worker 3 normally, using the commands from section 9.

6. Wait about 30 seconds. On the coordinator:

```bash
sudo wc -l /data/mr/output/mr-out-*
```

Expected:

```text
8773 total
```

Point out: the killed worker's tasks were reassigned to the remaining workers, and the final result is still correct.

### Demo A2: lost map output after map completion

Demo A covers a worker failing while it still holds tasks. This demo covers the more specific requirement: a worker **finishes** a Map task, then crashes before all Reduce tasks have fetched its intermediate files. Its completed Map task must be re-executed.

1. Reset state, then start the coordinator as in section 8.

2. Start **only worker 1**, but advertise an unreachable Fetch address. Keep `-listen=:1235` correct, but set `-address=<W1_PRIVATE_IP>:19999`. Port `19999` is unused, so reducers cannot fetch this worker's map output.

```bash
docker run -d --name worker \
  -p 1235:1235 \
  -v /data/mr/work:/work \
  mr-advanced:latest \
  /app/worker \
    -coordinator=<COORDINATOR_PRIVATE_IP>:1234 \
    -listen=:1235 \
    -address=<W1_PRIVATE_IP>:19999 \
    -work=/work \
    -plugin=/app/wc.so
```

This deterministically simulates a worker whose Map output is unreachable after completion. You do not need to catch a timing window.

3. Wait about 5–10 seconds. On worker 1, show that the reducer cannot Fetch the completed Map output:

```bash
docker logs worker
```

Expected line (the task/attempt numbers will be different):

```text
reduce task 0 attempt 2 failed: fetch map 0 attempt 1: fetch from <W1_PRIVATE_IP>:19999: connect: connection refused
```

Tell the TA: "The Map task completed, but its output is unreachable. The worker called `Coordinator.ReportLostMap`, so the coordinator must reset and re-run that Map task."

You do **not** need to inspect `coordinator-state.json` for this demo. The worker log is the direct evidence.

4. Kill worker 1:

```bash
docker rm -f worker
```

Point out: the worker that produced the map output is now gone, matching the crash case in the specification.

5. Now start worker 2 and worker 3 normally, using section 9.

They will re-execute the Map task with a reachable address, then finish the Reduce tasks.

6. Wait about 30–60 seconds, then check:

```bash
sudo wc -l /data/mr/output/mr-out-*
```

Expected:

```text
8773 total
```

Point out: the completed Map task was re-executed because its output was lost, and the final result is still correct.

### Demo B: coordinator failure

1. Reset state.
2. Start the coordinator.
3. Start only worker 1 with `-e MR_SLOW=1`. Do not start worker 2 / worker 3 yet.
4. Wait about 3 seconds. Show that the job is still incomplete:

```bash
sudo ls /data/mr/output
```

5. Kill the coordinator:

```bash
docker rm -f coordinator
```

6. Show that the worker is still alive. Then immediately start the coordinator again with the same command from section 8.
7. Now start worker 2 and worker 3 normally, using the commands from section 9.
8. Wait about 30 seconds.
9. Check:

```bash
sudo wc -l /data/mr/output/mr-out-*
```

Expected:

```text
8773 total
```

Point out: coordinator state was persisted in `/data/mr/state`, so the job continued after restart.

### Demo C: slow worker and speculation

This demonstrates requirement 2.3. Compare the same job with speculation enabled and disabled.

Run 1, with speculation enabled:

1. Reset state.
2. Start the coordinator normally, without `MR_NOSPEC`.
3. Start worker 1 with `-e MR_SLOW=1`, then start worker 2 and worker 3 normally.
4. On the coordinator, wait for completion and measure the time:

```bash
time docker wait coordinator
```

Run 2, with speculation disabled:

1. Reset state.
2. Start the coordinator with the environment variable `MR_NOSPEC=1`:

```bash
docker run -d --name coordinator \
  -e MR_NOSPEC=1 \
  -p 1234:1234 \
  -v /data/mr/state:/data/state \
  -v /data/mr/output:/data/output \
  mr-advanced:latest \
  /app/coordinator \
    -listen=:1234 \
    -state=/data/state \
    -output=/data/output \
    /inputs/pg-being_ernest.txt \
    /inputs/pg-dorian_gray.txt
```

3. Start the same three workers; worker 1 still uses `-e MR_SLOW=1`.
4. Measure again:

```bash
time docker wait coordinator
```

The run with speculation should finish noticeably faster than the run with `MR_NOSPEC=1`. Point out: the slow worker's task was copied to another worker instead of waiting for the straggler.

---

## 13. Troubleshooting

| Symptom | Meaning | What to check |
|---|---|---|
| `Connection refused` on 1234 | Traffic reached the host, but no coordinator is listening | Start the coordinator; check `docker ps -a` |
| `Connection timed out` on 1234 or 1235 | Likely security group problem | Check inbound rules and that all instances use the same SG |
| Coordinator exits immediately with code 0 | It loaded a completed state | Delete `/data/mr/state/coordinator-state.json` and retry |
| `nc: command not found` | ncat is not installed | `sudo dnf install -y nmap-ncat` |
| `curl: Protocol telnet is disabled` | curl telnet is disabled | Use `nc` instead |
| `wc -l` prints `0 total` | Output files are root-only | Use `sudo wc -l ...` |

Connectivity checks:

From a worker:

```bash
nc -vz <COORDINATOR_PRIVATE_IP> 1234
```

From the coordinator:

```bash
nc -vz <W1_PRIVATE_IP> 1235
nc -vz <W2_PRIVATE_IP> 1235
nc -vz <W3_PRIVATE_IP> 1235
```

---

## 14. Cleanup

Stop all containers if you want to keep the instances:

```bash
docker rm -f coordinator
docker rm -f worker
```

When finished with AWS, stop or terminate all 4 EC2 instances from the console to avoid charges.

Delete S3 objects only if you no longer need the results.

---

## 15. Minimal checklist for demonstrating success

Show these four things:

1. EC2 console: 4 instances with 4 different private IPs.
2. Coordinator terminal: `sudo wc -l /data/mr/output/mr-out-*` shows `8773 total`.
3. Worker terminal: `docker ps -a | grep worker` shows the worker container on a different machine.
4. Security group: inbound rules for 22, 1234, and 1235.

If you also perform Demo A, show that killing one worker does not change the final result.
