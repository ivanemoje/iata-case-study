output "vpc_id" { value = aws_vpc.this.id }
output "private_subnet_ids" { value = aws_subnet.private[*].id }
output "private_subnet_azs" { value = aws_subnet.private[*].availability_zone }
output "streaming_security_group_id" { value = aws_security_group.streaming.id }
