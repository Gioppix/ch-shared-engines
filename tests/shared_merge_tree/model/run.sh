#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 && ( $# != 3 || ${3-} != --recovery-only ) ]]; then
    echo "Usage: $0 path/to/tla2tools.jar build-directory [--recovery-only]" >&2
    exit 2
fi

jar=$(realpath -e "$1")
mkdir -p "$2"
run=$(mktemp -d "$2/tlc.XXXXXXXX")
src=$(dirname "${BASH_SOURCE[0]}")
cp "$src"/*.tla "$src"/*.cfg "$run/"
cd "$run"
echo "Logs in $PWD"

check()
{
    local fault=$1 expected_status=$2 expected_message=$3 config=${5:-$model}
    local status=0 log="test_${config}_$fault.log"
    sed "s/${4:-Fault} = \"None\"/${4:-Fault} = \"$fault\"/" "${config}.cfg" > "${config}_$fault.cfg"
    java -Xmx768m -XX:ActiveProcessorCount=2 -XX:+UseParallelGC -Djava.io.tmpdir="$PWD" \
        -jar "$jar" -workers 1 -noGenerateSpecTE -config "${config}_$fault.cfg" "$model.tla" > "$log" 2>&1 || status=$?

    if [[ $status != "$expected_status" ]] || ! grep -Fq "$expected_message" "$log"; then
        echo "Unexpected TLC result for $fault (exit $status), see $PWD/$log" >&2
        exit 1
    fi

    echo "$config $fault  $expected_message"
    grep '^[0-9]* states generated,' "$log"
}

# Recovery after Keeper loss has separate bounds and controls.
if [[ ${3-} == --recovery-only ]]; then
    model=ValidateChain
    check None 0 'Model checking completed. No error has been found.'
    check EarlyFold 12 'Invariant I22 is violated'
    check EarlyFold 12 'Invariant Healthy is violated' Fault ValidateHealth
    check SyncFirst 12 'Invariant Healthy is violated'
    check SkipVersion 12 'Invariant Healthy is violated'
    check NoRelist 12 'Invariant Healthy is violated'

    model=ValidateLoad
    check None 0 'Model checking completed. No error has been found.'
    check None 0 'Model checking completed. No error has been found.' Fault ValidateLoadThree
    check BeginAgain 13 'Action property Steady is violated'
    check AccuseAtOnce 12 'Invariant Healthy is violated'
    check TrustVersion 12 'Invariant Complete is violated'
    check NoCompare 12 'Invariant Complete is violated'
    check LateLimit 12 'Invariant Complete is violated' Fault ValidateLoadThree
    check PassedProbe 12 'Invariant NoPassed is violated'
    check InsideProbe 12 'Invariant NoInside is violated'
    check AlarmProbe 12 'Invariant NoAlarm is violated'

    model=ActivateChain
    check None 0 'Model checking completed. No error has been found.'
    check LatestCandidate 12 'Invariant I22 is violated'
    check OwnSnapshot 12 'Invariant I22 is violated'

    model=DelayedStop
    check None 0 'Model checking completed. No error has been found.'
    check NoTable 12 'Invariant RightTable is violated'
    check NameOnly 12 'Invariant RightTable is violated'
    check NoGeneration 12 'Invariant RightTable is violated'

    model=OldKeeper
    check None 0 'Model checking completed. No error has been found.'
    check None 0 'Model checking completed. No error has been found.' Fault OldKeeperJoin
    check None 0 'Model checking completed. No error has been found.' Fault OldKeeperInsert
    check None 12 'Invariant NeverDeletes is violated' Fault OldKeeperReach
    check None 12 'Invariant NeverDeletes is violated' Fault OldKeeperJoinReach
    check NoProof 12 'Invariant KeepsClaim is violated'
    check CompareNumbers 12 'Invariant KeepsClaim is violated'
    check LookAtNext 12 'Invariant KeepsClaim is violated'
    check Rewrite 12 'Invariant KeepsClaim is violated'
    check ProofOutlivesSession 12 'Invariant KeepsClaim is violated'
    check AnyKnownMark 12 'Invariant KeepsClaim is violated'
    check MarkIsThere 12 'Invariant KeepsClaim is violated'
    check KeeperFirst 12 'Invariant NoFalseAlarm is violated'
    check DoubtIsAlarm 12 'Invariant NoFalseAlarm is violated'
    check NoWait 12 'Invariant KeepsTable is violated' Fault OldKeeperJoin
    check NoComparison 12 'Invariant KeepsTable is violated' Fault OldKeeperJoin
    check AnswerInNextSession 12 'Invariant KeepsTable is violated' Fault OldKeeperJoin
    check DiscardInNextSession 12 'Invariant ObjectsAreThere is violated' Fault OldKeeperInsert
    check SweepWithoutComparison 12 'Invariant ObjectsAreThere is violated' Fault OldKeeperInsert

    model=Successor
    check None 0 'Model checking completed. No error has been found.'
    check SkipMarker 12 'Invariant I34 is violated'
    check AssumeSuccess 12 'Invariant I24 is violated'
    check IgnoreDisabled 12 'Invariant I24 is violated'
    check Overwrite 12 'Invariant I24 is violated'
    check IgnoreWinner 12 'Invariant I24 is violated'
    check LostSource 12 'Invariant I24 is violated'
    check OwnBase 12 'Invariant I32 is violated'
    check TrimStart 12 'Invariant I32 is violated'
    check ByPosition 12 'Invariant SelectedBase is violated'
    check FirstHop 12 'Invariant I31 is violated'
    check EarlyDelete 12 'Invariant Frozen is violated'
    # It violates both temporal properties, and TLC reports the one that it finds first, so the configuration has only one of them.
    check NoRetry 13 'Temporal property EventuallyOwned was violated' Fault SuccessorOwned
    check MissEnd 13 'Temporal property EventuallyPublished was violated'
    check StopOnDecision 13 'Temporal property EventuallyPublished was violated'

    model=Leftovers
    check None 0 'Model checking completed. No error has been found.'
    check None 0 'Model checking completed. No error has been found.' Fault LeftoversLoss
    check NoEnd 12 'Invariant ObjectsAreThere is violated'
    check AssumeDecision 12 'Invariant ObjectsAreThere is violated'
    check IgnoreEnd 12 'Invariant ObjectsAreThere is violated'
    check SilentShare 12 'Invariant ObjectsAreThere is violated'
    check BeforeDecision 12 'Invariant CanComeBack is violated'
    check BeforeDecision 12 'Invariant ObjectsAreThere is violated' Fault LeftoversLoss
    check EarlyPredecessor 12 'Invariant CanComeBack is violated'
    check EarlyPredecessor 12 'Invariant ObjectsAreThere is violated' Fault LeftoversLoss
    check Overwrite 12 'Invariant Once is violated'
    check Overwrite 12 'Invariant ObjectsAreThere is violated' Fault LeftoversLoss
    check ForgetEnd 12 'Invariant ObjectsAreThere is violated' Fault LeftoversLoss
    check OnlyOwner 13 'Temporal property EventuallyGone was violated'

    model=Abandon
    check None 0 'Model checking completed. No error has been found.'
    check LeakRef 12 'Invariant I10 is violated'
    check DeleteBlob 12 'Invariant I31 is violated'
    check NoGuard 12 'Invariant I31 is violated'
    check RemoveOnly 13 'Temporal property Reusable was violated'
    check NoReservation 13 'Temporal property Reusable was violated'
    check NoException 13 'Temporal property Reusable was violated'

    model=AttemptCleanup
    check None 0 'Model checking completed. No error has been found.'
    check TableFirst 12 'Invariant Classifiable is violated'
    check AfterCopy 12 'Invariant Tracked is violated'
    check NoEndRead 12 'Invariant Discovered is violated'
    check OwnCopies 12 'Invariant I31 is violated'
    check EmptyList 12 'Invariant NotEarly is violated'
    check NoAudit 13 'Temporal property Accounted was violated'

    model=CreateFollow
    check None 0 'Model checking completed. No error has been found.'
    check ListOnly 12 'Invariant I26 is violated'

    model=Replaced
    check None 0 'Model checking completed. No error has been found.'
    check OnlyObserver 12 'Invariant I34 is violated'
    check BeforeSend 12 'Invariant I34 is violated'
    check JoinedInsert 12 'Invariant I34 is violated'
    check DeltaAfter 12 'Invariant ChainEnds is violated'
    check SkipClosed 12 'Invariant I27 is violated'
    check DropCommitted 12 'Invariant I25 is violated'
    check NoPosition 12 'Invariant I21 is violated'
    check JoinProbe 12 'Invariant NoJoinWitness is violated'

    model=DeltaFloor
    check None 0 'Model checking completed. No error has been found.'
    check OnlyList 12 'Invariant I33 is violated'
    check NoBaseId 12 'Invariant I33 is violated'
    check SkipCompare 12 'Invariant I33 is violated'
    check JoinOnly 12 'Invariant I33 is violated'

    model=BaseFloor
    check None 0 'Model checking completed. No error has been found.'
    check SamePosition 12 'Invariant Recoverable is violated'
    check SameBases 12 'Invariant Stable is violated'
    check DeltaAtBase 12 'Invariant Recoverable is violated'
    check NoBase 12 'Invariant Recoverable is violated'
    check BaseFirst 12 'Invariant Recoverable is violated'
    check TwoProbe 12 'Invariant NoTwoWitness is violated'

    model=DeltaWrite
    check None 0 'Model checking completed. No error has been found.'
    check SeparateKeys 12 'Invariant I33 is violated'
    check PositionOnly 12 'Invariant I33 is violated'

    model=FirstBase
    check None 0 'Model checking completed. No error has been found.'
    check OpenBase 12 'Invariant I25 is violated'

    # Retain regression cases for the earlier proposal.
    model=Takeover
    check None 0 'Model checking completed. No error has been found.'
    check SkipClaim 12 'Invariant I24 is violated'
    check ForgetClaim 12 'Invariant I24 is violated'
    check UncheckedDrop 12 'Invariant I24 is violated'
    check EarlyCheck 12 'Invariant I24 is violated'
    check StaleCandidate 12 'Invariant I24 is violated'
    check ListFirst 12 'Invariant I24 is violated'
    check SkipDurability 12 'Invariant I21 is violated'

    model=ResolvedMark
    check None 0 'Model checking completed. No error has been found.'
    check SplitAllocation 12 'Invariant I27 is violated'
    check ForgetUnknown 12 'Invariant I27 is violated'
    check ForgetHistory 12 'Invariant I25 is violated'

    model=EnableRecovery
    check None 0 'Model checking completed. No error has been found.'
    check OldBase 12 'Invariant I21 is violated'

    model=Move
    check None 0 'Model checking completed. No error has been found.'
    check ListBeforeClose 12 'Invariant I28 is violated'
    check EarlyDelta 12 'Invariant I28 is violated'
    check LocalList 12 'Invariant I28 is violated'

    model=MoveOrder
    check None 0 'Model checking completed. No error has been found.'
    check NoPrior 12 'Invariant I28 is violated'
    check ReverseOrder 13 'Temporal property Progress was violated'

    model=MoveMode
    check None 0 'Model checking completed. No error has been found.'
    check ResetFirst 12 'Invariant I28 is violated'
    check LateMove 12 'Invariant I28 is violated'
    check DropFirst 12 'Invariant I28 is violated'
    exit 0
fi

model=FailureWindows
check None 0 'Model checking completed. No error has been found.'
check ReconnectProbe 12 'Invariant NoCallbackWitness is violated' Probe
check RestartProbe 12 'Invariant NoCallbackWitness is violated' Probe
check CrashProbe 12 'Invariant NoCallbackWitness is violated' Probe
check RevokeAck 12 'Invariant AckWasPublished is violated'
check LostWorker 12 'Invariant CallbackRouting is violated'
check ExpiredCommit 12 'Invariant SessionWasLive is violated'
check Rollback 12 'Invariant ActiveHasBlob is violated'
check Unfenced 12 'Invariant ActiveHasBlob is violated'
check FastClock 12 'Invariant PinHasBlob is violated'
check StaleReader 12 'Invariant NoMissingRead is violated'
check OneSweep 13 'Temporal property EventuallyCollected was violated'

model=Partition
check None 0 'Model checking completed. No error has been found.'
check Endpoints 12 'Invariant I6 is violated'
check ReuseUid 12 'Invariant I4 is violated'
check NoCancel 12 'Invariant I19 is violated'
check NoSync 12 'Invariant I19 is violated'
check IgnoreVoid 12 'Invariant I14 is violated'
check VersionOnly 12 'Invariant I14 is violated'
check Regress 12 'Invariant I19 is violated'

model=Ownership
check None 0 'Model checking completed. No error has been found.'
check LateRegister 12 'Invariant I9 is violated'
check IgnoreUse 12 'Invariant I9 is violated'
check UncheckedSource 12 'Invariant I9 is violated'
check EarlyUnref 12 'Invariant I9 is violated'
check ReverseScan 12 'Invariant I1 is violated'
check EarlyPositions 12 'Invariant I9 is violated'
check EarlyRefs 12 'Invariant I9 is violated'

model=DropTable
check None 0 'Model checking completed. No error has been found.'
check NoSourceMarker 12 'Invariant I16 is violated'
check EarlyDropUnref 12 'Invariant I10 is violated'
check NoFinalMarker 12 'Invariant I1 is violated'

model=Recovery
check None 0 'Model checking completed. No error has been found.'
check NoConsume 12 'Invariant I5 is violated'
check SkipFinalEpoch 12 'Invariant FinalProof is violated'
check BlindScan 12 'Invariant I5 is violated'
check BlindScan 12 'Invariant I1 is violated' Fault RecoveryDelete
check NoScanSync 12 'Invariant I5 is violated'
check AssumeAbsent 12 'Invariant I5 is violated'
check AssumeExpired 12 'Invariant I5 is violated'
check CurrentOwner 12 'Invariant FenceLifetime is violated'
check AnyExpiry 12 'Invariant FenceLifetime is violated'
check SweepOpen 12 'Invariant I1 is violated'
check TrimHead 12 'Invariant I13 is violated'
check StaleClose 12 'Invariant FreshClosure is violated'
check RecursiveClose 12 'Invariant CleanerRespectsActive is violated'
check ReplaceProbe 12 'Invariant NoReplacementWitness is violated'
check IgnoreEpoch 12 'Invariant I1 is violated'
check NoFloor 12 'Invariant I20 is violated'
check ReuseFence 12 'Invariant I5 is violated'

model=ReplicaLog
check None 0 'Model checking completed. No error has been found.'
check MissingEntry 12 'Invariant I11 is violated'
check DoubleRead 12 'Invariant I12 is violated'
check SkipSwitch 12 'Invariant I12 is violated'
check SkipMissing 12 'Invariant I12 is violated'
check IgnoreLock 12 'Invariant I15 is violated'

model=VoidRange
check None 0 'Model checking completed. No error has been found.'
check LastBlock 12 'Invariant I14 is violated'
check EarlyClean 12 'Invariant I19 is violated'
check TokensFirst 12 'Invariant I19 is violated'

model=OpenSweep
check None 0 'Model checking completed. No error has been found.'
check ApplyFirst 12 'Invariant I9 is violated'
check ClosedOnly 13 'Temporal property I18 was violated'

model=Join
check None 0 'Model checking completed. No error has been found.'
check SkipChildren 12 'Invariant I16 is violated'
check SkipMarker 12 'Invariant I16 is violated'
check NoFormatCheck 12 'Invariant I16 is violated'
check NoEpochBump 12 'Invariant I16 is violated'
check NoEpochCheck 12 'Invariant I16 is violated'

model=MergeGap
check None 0 'Model checking completed. No error has been found.'
check FencesFirst 12 'Invariant I3 is violated'
check RawSuffix 12 'Invariant I3 is violated'
check OldConnection 12 'Invariant I3 is violated'
check StaleNow 12 'Invariant I3 is violated'
check MergeProbe 12 'Invariant NoMergeWitness is violated'

model=Assignment
check None 0 'Model checking completed. No error has been found.'
check Targets 12 'Invariant NoCrossing is violated'
check IgnoreMap 12 'Invariant NoConflict is violated'
check SplitList 12 'Invariant NoConflict is violated'
check SkipVersion 12 'Invariant NoConflict is violated'
check LateContent 12 'Invariant InputsLive is violated'
check StaleHead 12 'Invariant InputsLive is violated'
check OvertakeProbe 12 'Invariant NoOvertakeWitness is violated'
check CancelProbe 12 'Invariant NoCancelWitness is violated'
check CommitProbe 12 'Invariant NoCommitWitness is violated'

model=PatchOrder
check None 0 'Model checking completed. No error has been found.'
check LateMutation 12 'Invariant InOrder is violated'
check IgnoreUpdate 12 'Invariant InOrder is violated'
check IgnoreUnknown 12 'Invariant InOrder is violated'
check SkipPatch 12 'Invariant InOrder is violated'
check Group 12 'Invariant InOrder is violated'
check SkipFirst 12 'Invariant InOrder is violated'
check SplitProbe 12 'Invariant NoSplitWitness is violated'
check CancelProbe 12 'Invariant NoCancelWitness is violated'
check BelowProbe 12 'Invariant NoBelowWitness is violated'
check RetryProbe 12 'Invariant NoRetryWitness is violated'

model=MutationOrder
check None 0 'Model checking completed. No error has been found.'
check LateVersion 12 'Invariant NoSkip is violated'
check SkipCheck 12 'Invariant NoSkip is violated'
check KeepNumber 12 'Invariant NoSkip is violated'
check RetryProbe 12 'Invariant NoRetryWitness is violated'

model=Reconnect
check None 0 'Model checking completed. No error has been found.'
check NoEpoch 12 'Invariant P0 is violated'
check Exists 12 'Invariant Owns is violated'
check SyncOnly 12 'Invariant Owns is violated'
check NoVersion 12 'Invariant Owns is violated'
check CompareEarly 12 'Invariant I30 is violated'
check SelectEarly 12 'Invariant I3 is violated'
check RetryProbe 12 'Invariant NoRetryWitness is violated'
check LateProbe 12 'Invariant NoLateWitness is violated'
check Exists 12 'Invariant NoTakeover is violated' Fault ReconnectLive
check NoVersion 12 'Invariant NoTakeover is violated' Fault ReconnectLive
check OldLoop 12 'Invariant Owns is violated'
check OldLoop 12 'Invariant NoTakeover is violated' Fault ReconnectLive

model=PatchTransfer
check None 0 'Model checking completed. No error has been found.'
check SilentPatch 12 'Invariant Preserved is violated'
check LateMove 12 'Invariant Preserved is violated'
check CachedParts 12 'Invariant Preserved is violated'
check SilentMove 12 'Invariant VoidRetained is violated'
check StaleContent 12 'Invariant VoidRetained is violated'
check BlockProbe 12 'Invariant NoBlockWitness is violated'
check RetryProbe 12 'Invariant NoRetryWitness is violated'
check MoveProbe 12 'Invariant NoMoveWitness is violated'

model=Discard
check None 0 'Model checking completed. No error has been found.'
check Both 12 'Invariant I5 is violated'
check Both 12 'Invariant NoLateDelete is violated' Fault DiscardLate

model=SweepJoin
check None 0 'Model checking completed. No error has been found.'
check OwnersFirst 12 'Invariant I1 is violated'
check StaleEpoch 12 'Invariant I1 is violated'
check CachedDetached 12 'Invariant I1 is violated'

model=IdleMark
check None 0 'Model checking completed. No error has been found.'
check OnlyOnTraffic 13 'Temporal property I18 was violated'
check OneWrite 13 'Temporal property I18 was violated'
check NoRestart 13 'Temporal property I18 was violated'
check NoLifetime 13 'Temporal property I18 was violated'

model=Drain
check None 0 'Model checking completed. No error has been found.'
check PartialEntry 12 'Invariant I11 is violated'
check SkipFollower 12 'Invariant I1 is violated'
check SkipPin 12 'Invariant I1 is violated'
check SkipDelta 12 'Invariant I21 is violated'

model=ReadFence
check None 0 'Model checking completed. No error has been found.'
check NoSync 12 'Invariant I29 is violated'
check SplitCheck 12 'Invariant I29 is violated'
check ServeClosed 12 'Invariant I29 is violated'

model=CleanSession
check None 0 'Model checking completed. No error has been found.'
check SkipHead 12 'Invariant I30 is violated'
check SkipWrites 12 'Invariant I30 is violated'
check MissingEpoch 12 'Invariant I30 is violated'
check ReuseProof 12 'Invariant I1 is violated'

model=TokenRead
check None 0 'Model checking completed. No error has been found.'
check NoTokenSync 12 'Invariant I14 is violated'
check ForgetHead 12 'Invariant ReadYourWrites is violated'

model=LogIdentity
check None 0 'Model checking completed. No error has been found.'
check NumbersOnly 12 'Invariant I30 is violated'
check IgnoreApplied 12 'Invariant I30 is violated'
check IgnoreAck 12 'Invariant I30 is violated'

model=LostJoin
check None 0 'Model checking completed. No error has been found.'
check NoEpoch 12 'Invariant Noticed is violated'
check NoHead 12 'Invariant Noticed is violated'
check NoId 12 'Invariant Noticed is violated'
check OnlyApplied 12 'Invariant Noticed is violated'
check Reopen 12 'Invariant Noticed is violated'
check Missing 12 'Invariant NoAlarm is violated'
check Tried 12 'Invariant NoAlarm is violated'
check NoSync 12 'Invariant NoAlarm is violated'
check NoMarker 12 'Invariant NoAlarm is violated'
check GapProbe 12 'Invariant NoGapWitness is violated'
check AgainProbe 12 'Invariant NoAgainWitness is violated'
check CloseProbe 12 'Invariant NoCloseWitness is violated'

model=LastReplica
check None 0 'Model checking completed. No error has been found.'
check ForgetOwner 12 'Invariant NewOwner is violated'
check NoStat 12 'Invariant NewOwner is violated'
check RemoveActive 12 'Invariant ActiveWins is violated'
check NoCVersion 12 'Invariant LastLeaves is violated'
check SkipChildren 12 'Invariant I16 is violated'
check TwoSteps 12 'Invariant KeepRow is violated'

model=TakeName
check None 0 'Model checking completed. No error has been found.'
check SkipCreation 12 'Invariant OneOwner is violated'
check SkipVersion 12 'Invariant OneOwner is violated'

model=EpochReuse
check None 0 'Model checking completed. No error has been found.'
check SkipList 12 'Invariant NeverReused is violated'
check SkipNode 12 'Invariant NeverReused is violated'
check SkipRevision 12 'Invariant NeverReused is violated'

model=DropMissing
check None 0 'Model checking completed. No error has been found.'
check StaleSuccess 12 'Invariant I19 is violated'
check ReuseBarrier 12 'Invariant I19 is violated'
check SuffixOnly 12 'Invariant I19 is violated'

model=MultiFence
check None 0 'Model checking completed. No error has been found.'
check SkipAttempt 12 'Invariant I5 is violated'
check SkipBlock 12 'Invariant I19 is violated'
check LeaveAttempt 12 'Invariant I5 is violated'
check MissingBlock 12 'Invariant AckHasCommit is violated'
check NoScan 12 'Invariant I5 is violated'
check AssumeExpired 12 'Invariant I5 is violated'
check CurrentOwner 12 'Invariant FenceLifetime is violated'
check AnyExpiry 12 'Invariant FenceLifetime is violated'

model=PositionOrder
check None 0 'Model checking completed. No error has been found.'
check NoCAS 12 'Invariant I13 is violated'
check NoFloor 12 'Invariant I20 is violated'
check SplitLock 12 'Invariant I1 is violated'
check NoCAS 12 'Invariant PinRetained is violated' Fault PositionPins
check NoDeferredPin 12 'Invariant I1 is violated'
check SkipSwitch 12 'Invariant I12 is violated'
check EarlyMark 12 'Invariant MarkSafe is violated'

model=GuardIdentity
check None 0 'Model checking completed. No error has been found.'
check table 12 'Invariant P0 is violated'
check epoch 12 'Invariant P0 is violated'
check dropping 12 'Invariant P0 is violated'

model=AttachName
check None 0 'Model checking completed. No error has been found.'
check Recreate 12 'Invariant OwnName is violated'
check ServerAlone 12 'Invariant OwnName is violated'
check UUIDAlone 12 'Invariant OwnName is violated'
check NoRecheck 12 'Invariant OwnName is violated'

model=Unopened
check None 0 'Model checking completed. No error has been found.'
check Reinsert 12 'Invariant I12 is violated'
check EraseOnError 12 'Invariant I12 is violated'
check SkipUnreadable 12 'Invariant I17 is violated'
check WaitAll 12 'Invariant I17 is violated'
check ForgetReader 12 'Invariant I17 is violated'
check RowOnError 12 'Invariant I17 is violated'
check SkipGap 12 'Invariant I3 is violated'
check UseUnopened 12 'Invariant Readable is violated'
check WaitForObject 13 'Temporal property Progress was violated'

model=CreateFence
check None 0 'Model checking completed. No error has been found.'
check Resend 12 'Invariant Marker is violated'
check DeleteRevoked 12 'Invariant Retained is violated'
check EarlyRetry 12 'Invariant NoOverlap is violated'
check EarlyRetry 12 'Invariant AfterDrop is violated' Fault CreateLate
check RegistryFirst 12 'Invariant Marker is violated'
check RandomOnly 12 'Invariant Marker is violated'
check NoSync 12 'Invariant Recognized is violated'
check SkipDropped 12 'Invariant Recognized is violated'
check SplitLookup 12 'Invariant Recognized is violated'
check NoRevoke 12 'Invariant OneAttempt is violated'
check NoRevoke 12 'Invariant AfterDrop is violated' Fault CreateLate

model=LogAuthor
check None 0 'Model checking completed. No error has been found.'
check IgnoreOpen 12 'Invariant Fresh is violated'
check CheckAfter 12 'Invariant Fresh is violated'
check SkipVersion 12 'Invariant Fresh is violated'
check SkipList 12 'Invariant Fresh is violated'
check NoProof 12 'Invariant Evidence is violated'
check IgnoreOpen 12 'Invariant I1 is violated' Fault LogAuthorBlob
check SampleOnly 12 'Invariant I1 is violated'

model=LostMarker
check None 0 'Model checking completed. No error has been found.'
check DeleteAbsent 12 'Invariant Discoverable is violated'
check DeleteRevoked 12 'Invariant Discoverable is violated'
check RegistryOnly 12 'Invariant Reserved is violated'

model=TokenSwap
check None 0 'Model checking completed. No error has been found.'
check Set 12 'Invariant I14 is violated'
check VersionOnly 12 'Invariant I14 is violated'
check Overwrite 12 'Invariant I14 is violated'
check AssumeDuplicate 12 'Invariant I14 is violated'
check SwapProbe 12 'Invariant NoSwapWitness is violated'
check CleanProbe 12 'Invariant NoCleanWitness is violated'

model=PartEpoch
check None 0 'Model checking completed. No error has been found.'
check OnlyFence 12 'Invariant I1 is violated'
check FirstOnly 12 'Invariant I1 is violated'
check LastOnly 12 'Invariant I1 is violated'
check CommitProbe 12 'Invariant NoCommitWitness is violated'
check SweepProbe 12 'Invariant NoSweepWitness is violated'

model=EpochLife
check None 0 'Model checking completed. No error has been found.'
check EarlyVersions 12 'Invariant Quiet is violated'
check SkipChildren 12 'Invariant Protected is violated'
check SkipSign 12 'Invariant Protected is violated'
check OwnTimeout 12 'Invariant FullInterval is violated'
check OwnerTimeout 12 'Invariant FullInterval is violated'
check OldWait 12 'Invariant LastContact is violated'
check ShortWait 12 'Invariant LastContact is violated'
check ObserverPeriod 12 'Invariant LastContact is violated'
check SlowSign 12 'Invariant LastContact is violated'
check SlowerSign 12 'Invariant LastContact is violated'
check HalfTimeout 12 'Invariant LastContact is violated'
check KeepClock 12 'Invariant FullInterval is violated'
check NoSign 12 'Invariant SignsDue is violated'
check PauseSign 12 'Invariant SignsDue is violated'
check SessionClock 12 'Invariant SignsDue is violated'
check LateReturn 12 'Invariant SignsDue is violated'
check QuietProbe 12 'Invariant NoQuietWitness is violated'
check BoundaryProbe 12 'Invariant NoBoundaryWitness is violated'

model=EpochClose
check None 0 'Model checking completed. No error has been found.'
check IgnoreReaders 12 'Invariant I1 is violated'
check LateAdmission 12 'Invariant I1 is violated'
check SkipLocalGuard 12 'Invariant I1 is violated'
check InactiveEnough 12 'Invariant I1 is violated'
check PinProbe 12 'Invariant NoPinnedWitness is violated'
check CleanProbe 12 'Invariant NoCleanWitness is violated'

model=CloseRemote
check None 0 'Model checking completed. No error has been found.'
check SkipSign 12 'Invariant Allowed is violated'
check SkipChildren 12 'Invariant Allowed is violated'
check EarlyStart 12 'Invariant Allowed is violated'
check EarlyLag 12 'Invariant Allowed is violated'
check SkipPosition 12 'Invariant Allowed is violated'
check Cversion 12 'Invariant Bounded is violated'
check IgnoreUse 12 'Invariant Pinned is violated'
check TableEpoch 12 'Invariant Reason is violated'
check NoSync 12 'Invariant Reason is violated'
check HideDamage 12 'Invariant Reason is violated'
check LagProbe 12 'Invariant NoLagWitness is violated'
check ReaderProbe 12 'Invariant NoReaderWitness is violated'

model=CleaningSet
check None 0 'Model checking completed. No error has been found.'
check IgnoreReference 12 'Invariant Kept is violated'
check EarlyDelete 12 'Invariant Listed is violated'
check EarlyFinish 12 'Invariant Tracked is violated'
check NoRetire 12 'Invariant Tracked is violated'
check Overwrite 12 'Invariant Listed is violated'
check NoPublishVersion 12 'Invariant Listed is violated'
check NoFinishVersion 12 'Invariant Listed is violated'
check NoRecord 12 'Invariant Backed is violated'
check OneRecord 12 'Invariant Backed is violated'
check FinishAll 12 'Invariant Tracked is violated'
check ForgetRefused 12 'Invariant Listed is violated'
check NoPublishMarker 12 'Invariant Backed is violated'
check NoFinishMarker 12 'Invariant NewTable is violated'
check RetireProbe 12 'Invariant NoRetireWitness is violated'
check RetryProbe 12 'Invariant NoRetryWitness is violated'
check PartProbe 12 'Invariant NoPartWitness is violated'

model=AlterOrder
check None 0 'Model checking completed. No error has been found.'
check NoWait 12 'Invariant Kept is violated'
check WaitForAlters 12 'Invariant Kept is violated'
check OnlyJobs 13 'Temporal property Progress was violated'
check OnlyWrites 13 'Temporal property Progress was violated'
check FreeAdd 12 'Invariant Kept is violated'
check MergeProbe 12 'Invariant NoMergeWitness is violated'
