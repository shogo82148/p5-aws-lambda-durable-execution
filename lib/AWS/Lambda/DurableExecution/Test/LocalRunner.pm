package AWS::Lambda::DurableExecution::Test::LocalRunner;
use 5.026000;
use utf8;
use strict;
use warnings;
use Carp qw(croak);
use Storable qw(dclone);
use AWS::Lambda::DurableExecution;
use AWS::Lambda::DurableExecution::Test::MemoryService;
use AWS::Lambda::DurableExecution::Test::Result;
use AWS::Lambda::DurableExecution::Test::Operation;

my $DEFAULT_MAX_INVOCATIONS = 50;

sub new {
    my ($class, %args) = @_;
    my $handler = $args{handler};
    croak 'handler is required' unless ref $handler eq 'CODE';
    my $max = $args{max_invocations} // $DEFAULT_MAX_INVOCATIONS;
    croak 'max_invocations must be a positive integer' unless $max =~ /\A[1-9][0-9]*\z/;
    my $self = bless {
        handler         => $handler,
        max_invocations => $max,
        lambda_context  => $args{lambda_context},
        service_args    => {
            (defined $args{arn} ? (arn => $args{arn}) : ()),
        },
    }, $class;
    $self->reset;
    return $self;
}

sub service { $_[0]->{service} }

sub reset { ## no critic (ProhibitBuiltinHomonyms)
    my $self = shift;
    $self->{service} = AWS::Lambda::DurableExecution::Test::MemoryService->new(%{ $self->{service_args} });
    $self->{last_output} = undef;
    return $self;
}

sub _start {
    my ($self, @args) = @_;
    my $service = $self->{service};
    if (!$service->is_started) {
        $service->start($args[0]);
        return;
    }
    croak 'the execution is already started. call it without the event to continue, or call reset to start over' if @args;
    my $status = $self->{last_output} ? $self->{last_output}{Status} : '';
    croak "the execution is already completed with $status. call reset to start over" if $status ne 'PENDING' && $status ne '';
}

sub _invoke_once {
    my $self = shift;
    local $AWS::Lambda::DurableExecution::CLIENT = $self->{service};
    my $output = $self->{service}->invoke($self->{handler}, lambda_context => $self->{lambda_context});
    croak 'the handler returned an unexpected response' unless ref $output eq 'HASH' && defined $output->{Status};
    $self->{last_output} = $output;
    return $output;
}

sub _result {
    my ($self, $output, %args) = @_;
    my $service = $self->{service};
    return AWS::Lambda::DurableExecution::Test::Result->new(
        output      => dclone($output),
        operations  => [ map { dclone($_) } $service->user_operations ],
        completed   => $service->completed ? dclone($service->completed) : undef,
        invocations => $service->invocations,
        cap_reached => $args{cap_reached},
    );
}

sub invoke {
    my ($self, @args) = @_;
    $self->_start(@args);
    return $self->_result($self->_invoke_once);
}

sub run {
    my ($self, @args) = @_;
    $self->_start(@args);
    my $service = $self->{service};
    # The service invokes the handler when an operation is ready.
    $service->advance if $self->{last_output} && !$service->has_updates;
    my $output;
    for (1 .. $self->{max_invocations}) {
        $output = $self->_invoke_once;
        return $self->_result($output) if $output->{Status} ne 'PENDING';
        # elapse the waits and the step retries.
        next if $service->advance;
        # blocked: only the test can complete them.
        return $self->_result($output) if $service->open_callbacks || $service->open_invokes;
        # nothing is pending. the service invokes the handler again.
    }
    return $self->_result($output, cap_reached => 1);
}

sub advance_time {
    my $self = shift;
    return $self->{service}->advance ? 1 : 0;
}

sub _wrap {
    my ($self, @raw) = @_;
    my $snapshot = [ map { dclone($_) } $self->{service}->user_operations ];
    my %by_id = map { $_->{Id} => $_ } @$snapshot;
    return map {
        AWS::Lambda::DurableExecution::Test::Operation->new(raw => $by_id{ $_->{Id} }, snapshot => $snapshot)
    } @raw;
}

#### callbacks

sub open_callbacks {
    my $self = shift;
    return $self->_wrap($self->{service}->open_callbacks);
}

sub open_callback {
    my ($self, $name) = @_;
    croak 'open_callback: name is required' unless defined $name;
    my $service = $self->{service};
    my @ops = grep {
        my $parent = defined $_->{ParentId} ? $service->operation($_->{ParentId}) : undef;
        # the callback of wait_for_callback is in a child context that has the name.
        ($_->{Name} // '') eq $name
            || ($parent && ($parent->{SubType} // '') eq 'WaitForCallback' && ($parent->{Name} // '') eq $name);
    } $service->open_callbacks;
    croak "open_callback: " . scalar(@ops) . " callbacks named '$name' are open" if @ops > 1;
    return undef unless @ops;
    return ($self->_wrap(@ops))[0];
}

sub _callback_id {
    my ($method, %args) = @_;
    my $callback_id = $args{callback_id};
    croak "$method: callback_id is required" unless defined $callback_id;
    return $callback_id;
}

sub send_callback_success {
    my ($self, %args) = @_;
    my $callback_id = _callback_id('send_callback_success', %args);
    $self->{service}->complete_callback($callback_id, result => $args{result});
    return;
}

sub send_callback_failure {
    my ($self, %args) = @_;
    my $callback_id = _callback_id('send_callback_failure', %args);
    $self->{service}->complete_callback($callback_id, status => 'FAILED', error => $args{error} // {});
    return;
}

sub send_callback_heartbeat {
    my ($self, %args) = @_;
    my $callback_id = _callback_id('send_callback_heartbeat', %args);
    $self->{service}->heartbeat_callback($callback_id);
    return;
}

sub timeout_callback {
    my ($self, %args) = @_;
    my $callback_id = _callback_id('timeout_callback', %args);
    $self->{service}->complete_callback($callback_id, status => 'TIMED_OUT', error => $args{error});
    return;
}

#### chained invokes

sub open_invokes {
    my $self = shift;
    return $self->_wrap($self->{service}->open_invokes);
}

# find the open invoke by the operation name, or by the function name.
sub _find_invoke {
    my ($self, $method, $name) = @_;
    croak "$method: name is required" unless defined $name;
    my @open = $self->{service}->open_invokes;
    my @ops = grep { ($_->{Name} // '') eq $name } @open;
    @ops = grep { !defined $_->{Name} && ($_->{_invoke}{options}{FunctionName} // '') eq $name } @open unless @ops;
    croak "$method: no open invoke is named '$name'" unless @ops;
    croak "$method: " . scalar(@ops) . " invokes named '$name' are open" if @ops > 1;
    return $ops[0];
}

sub complete_invoke {
    my ($self, $name, %args) = @_;
    my $op = $self->_find_invoke('complete_invoke', $name);
    $self->{service}->complete_invoke($op->{Id}, result => $args{result});
    return;
}

sub fail_invoke {
    my ($self, $name, %args) = @_;
    my $op = $self->_find_invoke('fail_invoke', $name);
    $self->{service}->complete_invoke($op->{Id}, status => 'FAILED', error => $args{error} // {});
    return;
}

sub timeout_invoke {
    my ($self, $name, %args) = @_;
    my $op = $self->_find_invoke('timeout_invoke', $name);
    $self->{service}->complete_invoke($op->{Id}, status => 'TIMED_OUT', error => $args{error});
    return;
}

sub stop_invoke {
    my ($self, $name, %args) = @_;
    my $op = $self->_find_invoke('stop_invoke', $name);
    $self->{service}->complete_invoke($op->{Id}, status => 'STOPPED', error => $args{error});
    return;
}

1;
__END__

=encoding utf-8

=head1 NAME

AWS::Lambda::DurableExecution::Test::LocalRunner - Run durable functions locally in tests.

=head1 SYNOPSIS

    use Test::More;
    use AWS::Lambda::DurableExecution::Test::LocalRunner;

    require './handler.pl';

    my $runner = AWS::Lambda::DurableExecution::Test::LocalRunner->new(
        handler => \&handle,
    );

    # runs the workflow until it completes, or until it waits for a callback.
    my $result = $runner->run({ items => ['apple'] });
    is $result->status, 'PENDING';

    # complete the callback, like the external system does.
    my $callback = $runner->open_callback('approval');
    $runner->send_callback_success(
        callback_id => $callback->callback_id,
        result      => '{"approved":true}',
    );

    $result = $runner->run;
    is $result->status, 'SUCCEEDED';
    is_deeply $result->result->{approval}, { approved => 1 };
    is $result->operation('create-order')->status, 'SUCCEEDED';

    done_testing;

=head1 DESCRIPTION

The runner runs a durable function in the test process, without AWS.
It keeps the checkpoints in memory (L<AWS::Lambda::DurableExecution::Test::MemoryService>),
and invokes the handler again and again like the durable execution service does:
the handler replays the completed operations, and continues from where it suspended.

Time is virtual. C<run> completes the waits and the step retries without sleeping.

Callbacks and chained invokes don't complete by themselves.
C<run> returns a C<PENDING> result when the execution waits for them.
Complete them with the methods below, and call C<run> again.

The handler runs in the test process, so mock the functions that your steps call as usual.

=head1 METHODS

=head2 new(%options)

=over

=item handler

Required. The Lambda handler: the code reference that C<durable_execution> returned, or a function that calls it.
The runner replaces the client of the durable execution APIs while it calls the handler.
A handler created with the C<client> option of C<durable_execution> keeps using that client, so don't pass it.

=item max_invocations

The maximum number of the invocations in a C<run>. The default is 50.

=item lambda_context

The second argument of the handler.

=item arn

The ARN of the durable execution.

=back

=head2 run([$event])

Starts the execution with C<$event>, or continues the started execution if C<$event> is omitted.
It invokes the handler and elapses the waits and the step retries
until the execution completes, waits for a callback or a chained invoke, or C<max_invocations> is reached.
Returns an L<AWS::Lambda::DurableExecution::Test::Result>.

The failure of the workflow is not an exception: the result has the status C<FAILED>.
C<run> dies only when the runner can't run the handler.

=head2 invoke([$event])

Invokes the handler only once, without elapsing time.
Returns an L<AWS::Lambda::DurableExecution::Test::Result>.

=head2 advance_time

Completes the started waits and makes the step retries ready.
Returns true if any operation changed.

=head2 reset

Discards the execution. The next C<run> starts a new execution.

=head2 open_callbacks

Returns the callbacks that wait for the result,
as L<AWS::Lambda::DurableExecution::Test::Operation>.

=head2 open_callback($name)

Returns the open callback that has the name, or C<undef>.
For C<wait_for_callback>, pass the name given to C<wait_for_callback>.
It dies if more than one callback has the name.

=head2 send_callback_success(callback_id => $id, result => $result)

Completes the callback successfully.
C<$result> is the raw payload, in JSON by default.
The arguments are the same as L<AWS::Lambda::DurableExecution::Client>.

=head2 send_callback_failure(callback_id => $id, error => \%error)

Fails the callback. C<%error> has C<ErrorType>, C<ErrorMessage>, C<ErrorData> and C<StackTrace>.

=head2 send_callback_heartbeat(callback_id => $id)

Sends a heartbeat. It dies if the callback is not open.

=head2 timeout_callback(callback_id => $id)

Times out the callback.

=head2 open_invokes

Returns the chained invokes that wait for the result,
as L<AWS::Lambda::DurableExecution::Test::Operation>.

=head2 complete_invoke($name, result => $result)

Completes the chained invoke successfully. C<$result> is the raw payload in JSON.
C<$name> is the name of the operation, or the function name if the invoke has no name.

=head2 fail_invoke($name, error => \%error)

Fails the chained invoke.

=head2 timeout_invoke($name), stop_invoke($name)

Times out or stops the chained invoke.

=head2 service

Returns the L<AWS::Lambda::DurableExecution::Test::MemoryService>, to check the checkpoints on the wire.

=head1 SEE ALSO

=over

=item L<Testing durable functions|https://docs.aws.amazon.com/durable-execution/testing/>

=back

=cut
