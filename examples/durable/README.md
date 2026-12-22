# Durable function example

## Build

```bash
make
```

It bundles `handler.pl` and `AWS::Lambda::DurableExecution` into `durable.zip`.
The module is copied into `extlocal`, and `handler.pl` adds it to `@INC`.

In your own project, pin the version of `AWS-Lambda-DurableExecution` in `cpanfile`
and install it into `extlocal` (or `local`) instead,
so that updates of the module never change the replay of running executions.

## Deploy

Create the function with the following settings:

- Runtime: `provided.al2023`
- Handler: `handler.handle`
- Layer: the Perl 5.44 runtime layer of [AWS::Lambda::AL2023](https://metacpan.org/pod/AWS::Lambda::AL2023)
- Durable configuration: enabled
- Execution role: the `AWSLambdaBasicDurableExecutionRolePolicy` managed policy
  (`lambda:CheckpointDurableExecution` and `lambda:GetDurableExecutionState`)

Durable functions require a qualified function ARN (a version or an alias) to invoke.

```bash
aws lambda publish-version --function-name durable-perl
```

```bash
aws lambda invoke --function-name durable-perl:1 --cli-binary-format raw-in-base64-out --payload '{"name":"perl"}' response.json
```
