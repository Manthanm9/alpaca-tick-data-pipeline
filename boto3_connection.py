import boto3

aws_console = boto3.session.Session(profile_name='default', region_name='ap-south-2')
iam_console = aws_console.resource('iam')

for user in iam_console.users.all():
    print(user)

s3 = aws_console.client('s3')
#
# print(dir(s3))
response = s3.list_buckets()
for bucket in response['Buckets']:
    print(bucket['Name'])

# for b in s3.buckets.all():
#     print(b.name)

ec2 = aws_console.client('ec2')

res = ec2.describe_instances()['Reservations']

print(res)
# for instance in res['Instances']:
#     print(instance['InstanceId'], instance['State']['Name'])