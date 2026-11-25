# AWS skeleton: VPC, EKS (runs the Docker images), MSK (Kafka), Keyspaces
# (managed Cassandra), ECR, and a Direct Connect gateway for the datacenters.
# This is a starting point to review, not a production-ready baseline.

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.70" }
  }
}

provider "aws" { region = var.region }

variable "region" { default = "eu-west-2" }
variable "name" { default = "payments" }
variable "dc_bgp_asn" {
  description = "BGP ASN of the on-premises datacenter routers"
  default     = 65010
}

data "aws_availability_zones" "az" { state = "available" }

module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 5.13"

  name            = var.name
  cidr            = "10.20.0.0/16"
  azs             = slice(data.aws_availability_zones.az.names, 0, 3)
  private_subnets = ["10.20.1.0/24", "10.20.2.0/24", "10.20.3.0/24"]
  public_subnets  = ["10.20.101.0/24", "10.20.102.0/24", "10.20.103.0/24"]

  enable_nat_gateway = true
  # Learn datacenter routes over BGP via the virtual private gateway.
  enable_vpn_gateway = true
}

module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 20.24"

  cluster_name    = var.name
  cluster_version = "1.31"
  vpc_id          = module.vpc.vpc_id
  subnet_ids      = module.vpc.private_subnets

  cluster_endpoint_public_access           = true
  enable_cluster_creator_admin_permissions = true

  eks_managed_node_groups = {
    default = {
      instance_types = ["m6i.large"]
      min_size       = 3
      max_size       = 6
      desired_size   = 3
    }
  }
}

resource "aws_security_group" "msk" {
  name   = "${var.name}-msk"
  vpc_id = module.vpc.vpc_id
  ingress {
    from_port       = 9092
    to_port         = 9098
    protocol        = "tcp"
    security_groups = [module.eks.node_security_group_id]
  }
}

resource "aws_msk_cluster" "kafka" {
  cluster_name           = var.name
  kafka_version          = "3.7.x"
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type   = "kafka.m5.large"
    client_subnets  = module.vpc.private_subnets
    security_groups = [aws_security_group.msk.id]
    storage_info { ebs_storage_info { volume_size = 100 } }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS_PLAINTEXT" # tighten to TLS and add TLS config in the Go client for production
    }
  }
}

# Amazon Keyspaces speaks CQL. It needs TLS and different consistency rules
# (LOCAL_QUORUM only), so the schema in pkg/store must be applied separately.
# Alternative: run Cassandra as a StatefulSet on EKS.
resource "aws_keyspaces_keyspace" "payments" { name = "payments" }

resource "aws_ecr_repository" "svc" {
  for_each             = toset(["payments-api", "gateway-connector", "ledger", "dashboard"])
  name                 = "${var.name}/${each.key}"
  image_tag_mutability = "IMMUTABLE"
  image_scanning_configuration { scan_on_push = true }
}

# --- Datacenter connectivity (see docs/datacenters.md) ----------------------
# Physical cross-connects land on a Direct Connect location; this is the AWS
# side. Each datacenter gets its own connection for resilience.
resource "aws_dx_gateway" "dc" {
  name            = "${var.name}-dc"
  amazon_side_asn = "64512"
}

resource "aws_vpn_gateway_attachment" "dc" {
  vpc_id         = module.vpc.vpc_id
  vpn_gateway_id = module.vpc.vgw_id
}

resource "aws_dx_gateway_association" "dc" {
  dx_gateway_id         = aws_dx_gateway.dc.id
  associated_gateway_id = module.vpc.vgw_id
  allowed_prefixes      = ["10.20.0.0/16"]
}

# Once the Direct Connect circuits are provisioned and you have their IDs, add
# aws_dx_private_virtual_interface resources for dc1 and dc2 using var.dc_bgp_asn.

output "eks_cluster_name" { value = module.eks.cluster_name }
output "msk_bootstrap_brokers" { value = aws_msk_cluster.kafka.bootstrap_brokers }
