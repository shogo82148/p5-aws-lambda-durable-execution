package AWS::Lambda::DurableExecution::Test::MemoryService;
use 5.026000;
use utf8;
use strict;
use warnings;
use Carp qw(croak);
use JSON::XS ();
use Storable qw(dclone);
use AWS::Lambda::DurableExecution::Error;

# An in-memory implementation of the durable execution service.
# It implements the client interface (checkpoint and get_execution_state),
# and drives invocations of a durable handler.

my $JSON = JSON::XS->new->allow_nonref->canonical;

# The fixed start time of executions, in milliseconds.
my $START_TIMESTAMP = 1700000000000;

my %DETAILS_KEY = (
    STEP           => 'StepDetails',
    CONTEXT        => 'ContextDetails',
    CALLBACK       => 'CallbackDetails',
    CHAINED_INVOKE => 'ChainedInvokeDetails',
    WAIT           => 'WaitDetails',
);

sub new {
    my ($class, %args) = @_;
    my $self = bless {
        arn          => $args{arn} // 'arn:aws:lambda:us-east-1:123456789012:function:test:$LATEST/durable-execution/exec-name/exec-id',
        operations   => {},
        order        => [],
        token_seq    => 0,
        token        => undef,
        callback_seq => 0,
        calls        => [],
        page_size    => $args{page_size}, # paginate the initial state if set
        updated      => {},
        revoke_token => $args{revoke_token}, # code ref: return true to omit the token
        invocations  => 0,
        completed    => undef,
    }, $class;
    $self->{token} = $self->_next_token;
    return $self;
}

sub arn { $_[0]->{arn} }
sub calls { $_[0]->{calls} }
sub invocations { $_[0]->{invocations} }
sub completed { $_[0]->{completed} }

sub _next_token {
    my $self = shift;
    $self->{token_seq}++;
    return "token$self->{token_seq}";
}

sub execution_id {
    my $self = shift;
    my @parts = split m{/}, $self->{arn};
    return $parts[-1];
}

sub is_started {
    my $self = shift;
    return exists $self->{operations}{ $self->execution_id };
}

sub start {
    my ($self, $input) = @_;
    croak 'the execution is already started' if $self->is_started;
    $self->_put({
        Id               => $self->execution_id,
        Type             => 'EXECUTION',
        Status           => 'STARTED',
        StartTimestamp   => $START_TIMESTAMP,
        ExecutionDetails => { InputPayload => $JSON->encode($input // {}) },
    });
}

sub _put {
    my ($self, $op) = @_;
    push @{ $self->{order} }, $op->{Id} unless $self->{operations}{ $op->{Id} };
    $self->{operations}{ $op->{Id} } = $op;
}

sub operation {
    my ($self, $id) = @_;
    return $self->{operations}{$id};
}

# all operations except the EXECUTION, in the order they were started.
sub user_operations {
    my $self = shift;
    return grep { $_->{Type} ne 'EXECUTION' } map { $self->{operations}{$_} } @{ $self->{order} };
}

sub find_operations {
    my ($self, %cond) = @_;
    return grep {
        my $op = $_;
        !grep { ($op->{$_} // '') ne $cond{$_} } keys %cond;
    } $self->user_operations;
}

# client interface
sub checkpoint {
    my ($self, %args) = @_;
    push @{ $self->{calls} }, { method => 'checkpoint', updates => dclone($args{updates}) };
    if ($args{checkpoint_token} ne $self->{token}) {
        AWS::Lambda::DurableExecution::Error::Checkpoint->throw(
            message   => "Invalid checkpoint token: $args{checkpoint_token}",
            retryable => 1,
        );
    }
    # validate the updates like the service does.
    for my $u (@{ $args{updates} }) {
        die "Payload must be a string" if ref $u->{Payload};
        die "Name is too long" if defined $u->{Name} && length $u->{Name} > 256;
    }
    my @changed;
    for my $u (@{ $args{updates} }) {
        my $op = $self->_apply($u);
        push @changed, _public($op) if $op;
    }
    my $revoke = $self->{revoke_token} && $self->{revoke_token}->($args{updates});
    my $is_terminal = grep { $_->{Type} eq 'EXECUTION' } @{ $args{updates} };
    $self->{token} = $self->_next_token;
    return {
        (($revoke || $is_terminal) ? () : (CheckpointToken => $self->{token})),
        NewExecutionState => { Operations => \@changed },
    };
}

sub get_execution_state {
    my ($self, %args) = @_;
    push @{ $self->{calls} }, { method => 'get_execution_state', marker => $args{marker} };
    if (($args{checkpoint_token} // '') ne $self->{token}) {
        AWS::Lambda::DurableExecution::Error::GetExecutionState->throw(
            message   => 'Invalid checkpoint token: ' . ($args{checkpoint_token} // ''),
            retryable => 1,
        );
    }
    my $start = $args{marker};
    my @ops = map { _public($self->{operations}{$_}) } @{ $self->{order} };
    my $size = $self->{page_size} // scalar @ops;
    my @page = grep { defined } @ops[$start .. $start + $size - 1];
    my $next = $start + $size < @ops ? $start + $size : undef;
    return {
        Operations => \@page,
        (defined $next ? (NextMarker => "$next") : ()),
    };
}

# a copy of the operation without the private fields.
sub _public {
    my $op = dclone(shift);
    delete $op->{$_} for grep { /^_/ } keys %$op;
    return $op;
}

sub _apply {
    my ($self, $u) = @_;
    my $id = $u->{Id};
    my $op = $self->{operations}{$id};
    my $type = $u->{Type};
    my $action = $u->{Action};

    if ($type eq 'EXECUTION') {
        $op->{Status} = $action eq 'SUCCEED' ? 'SUCCEEDED' : 'FAILED';
        $self->{completed} = { Status => $op->{Status}, Result => $u->{Payload}, Error => $u->{Error} };
        return $op;
    }

    if ($action eq 'START') {
        die "operation $id already started" if $op && $type ne 'STEP';
        $op //= {
            Id             => $id,
            Type           => $type,
            (defined $u->{SubType}  ? (SubType  => $u->{SubType})  : ()),
            (defined $u->{Name}     ? (Name     => $u->{Name})     : ()),
            (defined $u->{ParentId} ? (ParentId => $u->{ParentId}) : ()),
            StartTimestamp => $START_TIMESTAMP,
        };
        $op->{Status} = 'STARTED';
        if ($type eq 'STEP') {
            $op->{StepDetails} //= { Attempt => 0 };
        } elsif ($type eq 'WAIT') {
            $op->{WaitDetails} = { ScheduledEndTimestamp => $START_TIMESTAMP + $u->{WaitOptions}{WaitSeconds} * 1000 };
            $op->{_wait_seconds} = $u->{WaitOptions}{WaitSeconds};
        } elsif ($type eq 'CALLBACK') {
            $self->{callback_seq}++;
            $op->{CallbackDetails} = { CallbackId => "callback$self->{callback_seq}" };
            $op->{_callback_options} = $u->{CallbackOptions};
        } elsif ($type eq 'CHAINED_INVOKE') {
            $op->{ChainedInvokeDetails} = {};
            $op->{_invoke} = { payload => $u->{Payload}, options => $u->{ChainedInvokeOptions} };
        } elsif ($type eq 'CONTEXT') {
            $op->{ContextDetails} = {};
        }
        $self->_put($op);
        return $op;
    }

    die "operation $id is not started" unless $op;
    my $key = $DETAILS_KEY{$type};
    if ($action eq 'SUCCEED') {
        $op->{Status} = 'SUCCEEDED';
        $op->{$key}{Result} = $u->{Payload} if defined $u->{Payload};
        if ($u->{ContextOptions} && $u->{ContextOptions}{ReplayChildren}) {
            $op->{$key}{ReplayChildren} = JSON::XS::true;
        }
    } elsif ($action eq 'FAIL') {
        $op->{Status} = 'FAILED';
        $op->{$key}{Error} = $u->{Error};
    } elsif ($action eq 'RETRY') {
        $op->{Status} = 'PENDING';
        $op->{StepDetails}{Attempt}++;
        $op->{StepDetails}{Error} = $u->{Error} if $u->{Error};
        $op->{StepDetails}{Result} = $u->{Payload} if defined $u->{Payload};
        $op->{_retry_delay} = $u->{StepOptions}{NextAttemptDelaySeconds};
    } else {
        die "unknown action $action";
    }
    return $op;
}

# Simulate the passage of time: elapse all the waits and step retries.
# Returns the number of the operations that became ready.
sub advance {
    my $self = shift;
    my $count = 0;
    for my $op ($self->user_operations) {
        if ($op->{Type} eq 'WAIT' && $op->{Status} eq 'STARTED') {
            $op->{Status} = 'SUCCEEDED';
            $self->{updated}{ $op->{Id} } = 1;
            $count++;
        } elsif ($op->{Type} eq 'STEP' && $op->{Status} eq 'PENDING') {
            $op->{Status} = 'READY';
            $self->{updated}{ $op->{Id} } = 1;
            $count++;
        }
    }
    return $count;
}

# the callbacks that wait for the result.
# whether some operations changed since the last invocation.
sub has_updates { scalar keys %{ $_[0]->{updated} } }

sub open_callbacks {
    my $self = shift;
    return grep { $_->{Status} eq 'STARTED' } $self->find_operations(Type => 'CALLBACK');
}

# the chained invokes that wait for the result.
sub open_invokes {
    my $self = shift;
    return grep { $_->{Status} eq 'STARTED' } $self->find_operations(Type => 'CHAINED_INVOKE');
}

sub _find_callback {
    my ($self, $callback_id) = @_;
    my ($op) = grep { $_->{CallbackDetails}{CallbackId} eq $callback_id } $self->find_operations(Type => 'CALLBACK');
    croak "callback $callback_id is not found" unless $op;
    croak "callback $callback_id is already completed" unless $op->{Status} eq 'STARTED';
    return $op;
}

# complete_callback($callback_id, result => $payload)
# complete_callback($callback_id, status => 'FAILED', error => \%error_object)
sub complete_callback {
    my ($self, $callback_id, %args) = @_;
    my $op = $self->_find_callback($callback_id);
    if (exists $args{result}) {
        $op->{Status} = 'SUCCEEDED';
        $op->{CallbackDetails}{Result} = $args{result};
    } else {
        $op->{Status} = $args{status} // 'FAILED';
        $op->{CallbackDetails}{Error} = $args{error} if defined $args{error};
    }
    $self->{updated}{ $op->{Id} } = 1;
}

sub heartbeat_callback {
    my ($self, $callback_id) = @_;
    $self->_find_callback($callback_id);
    return;
}

# complete_invoke($operation_id, result => $payload)
# complete_invoke($operation_id, status => 'FAILED', error => \%error_object)
sub complete_invoke {
    my ($self, $id, %args) = @_;
    my $op = $self->{operations}{$id};
    croak "invoke $id is not found" unless $op && $op->{Type} eq 'CHAINED_INVOKE';
    croak "invoke $id is already completed" unless $op->{Status} eq 'STARTED';
    if (exists $args{result}) {
        $op->{Status} = 'SUCCEEDED';
        $op->{ChainedInvokeDetails}{Result} = $args{result};
    } else {
        $op->{Status} = $args{status} // 'FAILED';
        $op->{ChainedInvokeDetails}{Error} = $args{error} if defined $args{error};
    }
    $self->{updated}{ $op->{Id} } = 1;
}

# invoke the handler once.
sub invoke {
    my ($self, $handler, %args) = @_;
    $self->{invocations}++;
    my @ops = map { _public($self->{operations}{$_}) } @{ $self->{order} };
    my %initial = (Operations => \@ops);
    if (my $size = $self->{page_size}) {
        if (@ops > $size) {
            $initial{Operations} = [ @ops[0 .. $size - 1] ];
            $initial{NextMarker} = "$size";
        }
    }
    my $payload = {
        DurableExecutionArn   => $self->{arn},
        CheckpointToken       => $self->{token},
        InitialExecutionState => \%initial,
        UpdatedOperationIds   => [ sort keys %{ $self->{updated} } ],
    };
    $self->{updated} = {};
    my $output = $handler->($payload, $args{lambda_context});
    # the response must be serializable as JSON
    JSON::XS->new->utf8->encode($output);
    return $output;
}

# invoke the handler until it completes.
sub run {
    my ($self, $handler, %args) = @_;
    my $max = $args{max_invocations} // 20;
    my $on_pending = $args{on_pending};
    for (1 .. $max) {
        my $out = $self->invoke($handler, %args);
        return $out if $out->{Status} ne 'PENDING';
        $on_pending->($self, $out) if $on_pending;
        $self->advance;
    }
    die "the execution did not complete in $max invocations";
}

1;
__END__

=encoding utf-8

=head1 NAME

AWS::Lambda::DurableExecution::Test::MemoryService - An in-memory durable execution service for tests.

=head1 SYNOPSIS

    use AWS::Lambda::DurableExecution::Test::MemoryService;

    my $service = AWS::Lambda::DurableExecution::Test::MemoryService->new;
    my $handler = durable_execution(\&workflow, client => $service);
    $service->start({ name => 'perl' });
    my $output = $service->invoke($handler);

=head1 DESCRIPTION

This is the low-level part of L<AWS::Lambda::DurableExecution::Test::LocalRunner>.
It keeps the checkpoints in memory, implements the client interface
(C<checkpoint> and C<get_execution_state>), and builds the invocation payloads of a durable handler.

Most tests should use L<AWS::Lambda::DurableExecution::Test::LocalRunner>.
Use this class to check the checkpoints on the wire.
The operations it returns are the raw hash references of the durable execution APIs.

=head1 METHODS

=head2 new(%options)

=over

=item arn

The ARN of the durable execution.

=item page_size

Paginate the execution state by this size.

=item revoke_token

A code reference that receives the checkpointed updates.
When it returns true, the response of the checkpoint omits the checkpoint token.

=back

=head2 start($input)

Starts the execution with the input event.

=head2 invoke($handler, %options)

Invokes the handler once, and returns its output.
The C<lambda_context> option is passed to the handler.

=head2 run($handler, %options)

Invokes the handler, elapsing the waits and step retries, until the execution completes.
It dies if the execution doesn't complete in C<max_invocations> (default 20) invocations.

=head2 advance

Completes all the started waits and makes the step retries ready.
Returns the number of the operations that changed.

=head2 complete_callback($callback_id, %args)

Completes the callback with C<result>, or with C<status> and C<error>.

=head2 has_updates

Returns true if some operations changed since the last invocation.

=head2 heartbeat_callback($callback_id)

Checks that the callback waits for the result.

=head2 complete_invoke($operation_id, %args)

Completes the chained invoke with C<result>, or with C<status> and C<error>.

=head2 operation($id), user_operations, find_operations(%cond), open_callbacks, open_invokes

Return the raw operations.

=head2 calls

The requests that the handler sent to the service.

=head2 invocations

The number of the invocations.

=head2 completed

The result or the error that the handler checkpointed on the execution, if any.

=cut
