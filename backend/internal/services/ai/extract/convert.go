package extract

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "orchhub/internal/gen/commonv1"
)

func ts(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

// ToProto converts a validated extraction to the wire type.
func ToProto(x *Extraction, model string) *commonv1.Extraction {
	if x == nil {
		return nil
	}
	return &commonv1.Extraction{
		IsJobRelated: x.IsJobRelated, EventType: x.EventType, ApplicationStatus: x.ApplicationStatus,
		CompanyName: x.CompanyName, RoleTitle: x.RoleTitle, ApplicationDate: ts(x.ApplicationDate),
		EventDate: ts(x.EventDate), Deadline: ts(x.Deadline), RecruiterName: x.RecruiterName,
		RecruiterEmail: x.RecruiterEmail, JobUrl: x.JobURL, ExternalRef: x.ExternalRef, Location: x.Location,
		EmploymentType: x.EmploymentType, NextAction: x.NextAction, ActionRequired: x.ActionRequired,
		UserApplied: x.UserApplied, Confidence: x.Confidence, SourceMessageId: x.SourceMessageID, Model: model,
	}
}
