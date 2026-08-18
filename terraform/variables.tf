# NHS Infrastructure Variables
variable "aws_region" {
  description = "AWS region for NHS Cloud deployment"
  type        = string
  default     = "eu-west-2" # London Region
}

variable "project_name" {
  description = "NHS Project Name"
  type        = string
  default     = "nhs-patient-analytics"
}

variable "environment" {
  description = "Deployment Environment"
  type        = string
  default     = "dev"
}
