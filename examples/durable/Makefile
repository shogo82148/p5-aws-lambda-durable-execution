.PHONY: all clean

all: durable.zip

# Bundle AWS::Lambda::DurableExecution from this repository into extlocal,
# so you can try the working copy on AWS Lambda.
durable.zip: handler.pl cpanfile
	rm -rf extlocal $@
	docker run --rm -v $(PWD):/var/task shogo82148/p5-aws-lambda:build-5.44.al2023 \
		cpanm --notest -L extlocal --installdeps .
	zip -r $@ handler.pl cpanfile extlocal

clean:
	rm -rf extlocal durable.zip
