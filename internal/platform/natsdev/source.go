package natsdev

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

// A declared MD source (E24-D005) is signed with its instance's own signing key, not with the account's. That key
// is scoped: the account JWT holds the permissions of every user it signs, with the instance written out and the
// user's name standing for source_id. A user signed with it that carries permissions of its own is refused by the
// server, so the key gives nothing beyond source workers of that one instance.

const (
	sourceRole = "md-source"
	nameTag    = "{{name()}}"
)

// SourceInbox is the reply prefix of one declared source, _INBOX_md_{source_id}. It has no trailing dot.
func SourceInbox(sourceID string) (string, error) {
	if !tokenOK(sourceID) {
		return "", errors.New("natsdev: source_id is not a single token")
	}
	return "_INBOX_" + PlaneMD + "_" + sourceID, nil
}

// sourcePerms are the allow lists of source id on inst: it publishes its feeds, answers its views and asks SYM.
func sourcePerms(inst, id string) (pub, sub []string) {
	return []string{"md.v1.f." + inst + "." + id + ".>", "sym"},
		[]string{"md.v1.view." + inst + "." + id + ".>", "sym.v1.changed.>", "_INBOX_" + PlaneMD + "_" + id + ".>"}
}

func sourceScope(inst, key string) *jwt.UserScope {
	s := jwt.NewUserScope()
	s.Key, s.Role = key, sourceRole
	s.Description = "declared MD sources of " + inst
	pub, sub := sourcePerms(inst, nameTag)
	s.Template.Pub.Allow.Add(pub...)
	s.Template.Sub.Allow.Add(sub...)
	s.Template.Resp = &jwt.ResponsePermission{MaxMsgs: responseMaxMsgs, Expires: responseTTL}
	return s
}

// SourceSigner signs the NATS user of a declared source's worker. The MD agent holds one and signs a user at every
// spawn; the seed goes into mdctl.InitPayload.nats and is never written anywhere. The JWT does not expire.
type SourceSigner struct {
	account string
	key     nkeys.KeyPair
}

// LoadSourceSigner reads the scoped signing key's seed at path, for the account whose public key is account.
func LoadSourceSigner(account, path string) (*SourceSigner, error) {
	if !nkeys.IsValidPublicAccountKey(account) {
		return nil, errors.New("natsdev: source signer: not an account public key")
	}
	kp, err := readKey(path, keyAccountKind)
	if err != nil {
		return nil, fmt.Errorf("natsdev: source signer: %w", err)
	}
	return &SourceSigner{account: account, key: kp}, nil
}

// Source is a new user for the worker of sourceID: its JWT, its seed, and the inbox prefix it must use.
func (s *SourceSigner) Source(sourceID string) (userJWT, seed, inbox string, err error) {
	return s.sign(sourceID)
}

// sign adds pubs to the user's own permissions. Only the check passes any: the server must refuse that user.
func (s *SourceSigner) sign(sourceID string, pubs ...string) (userJWT, seed, inbox string, err error) {
	inbox, err = SourceInbox(sourceID)
	if err != nil {
		return "", "", "", err
	}
	kp, err := nkeys.CreateUser()
	if err != nil {
		return "", "", "", err
	}
	pub, err := kp.PublicKey()
	if err != nil {
		return "", "", "", err
	}
	uc := jwt.NewUserClaims(pub)
	uc.Name, uc.IssuerAccount = sourceID, s.account
	uc.SetScoped(true)
	uc.Pub.Allow.Add(pubs...)
	token, err := uc.Encode(s.key)
	if err != nil {
		return "", "", "", fmt.Errorf("natsdev: source user jwt: %w", err)
	}
	sd, err := kp.Seed()
	if err != nil {
		return "", "", "", err
	}
	return token, string(sd), inbox, nil
}

// checkSources signs two sources of k's instance and checks that each reaches its own subjects and nothing else.
func checkSources(url string, lay Layout, k SourceKey) error {
	const mine, theirs = "00000000000000aa", "00000000000000bb"
	signer, err := LoadSourceSigner(lay.Manifest.Account, filepath.Join(lay.Dir, filepath.FromSlash(k.SigningKeyFile)))
	if err != nil {
		return err
	}
	dial := func(id string, pubs ...string) (*nats.Conn, error) {
		token, seed, inbox, err := signer.sign(id, pubs...)
		if err != nil {
			return nil, err
		}
		kp, err := nkeys.FromSeed([]byte(seed))
		if err != nil {
			return nil, err
		}
		return dialCaller(url, &memUser{name: id, jwt: token, kp: kp, inbox: inbox})
	}
	caller, err := newCaller(lay, k.Inst)
	if err != nil {
		return err
	}
	src, err := dial(mine)
	if err != nil {
		return fmt.Errorf("natsdev: source of %s: %w", k.Inst, err)
	}
	defer src.Close()
	sess, err := dialCaller(url, caller)
	if err != nil {
		return err
	}
	defer sess.Close()
	if err := deliver(src, "md.v1.f."+k.Inst+"."+mine+".trade.BTC", sess); err != nil {
		return err
	}
	if err := roundTrip(url, caller, src, "md.v1.view."+k.Inst+"."+mine+".trade.BTC", ""); err != nil {
		return err
	}
	for _, s := range []string{"sym.v1.changed.>", "_INBOX_md_" + mine + ".>"} {
		if err := allowSub(src, s); err != nil {
			return fmt.Errorf("natsdev: source %s: %w", s, err)
		}
	}
	other := foreignInst(k.Inst)
	for _, c := range []struct {
		what string
		do   func(*nats.Conn) error
	}{
		{"publish the built-in feed", publishTo("md.v1.f." + k.Inst + ".trade.BTC")},
		{"publish another source", publishTo("md.v1.f." + k.Inst + "." + theirs + ".trade.BTC")},
		{"publish another instance", publishTo("md.v1.f." + other + "." + mine + ".trade.BTC")},
		{"publish td.order", publishTo("td.order." + checkTDInst + ".7")},
		{"publish sym.v1.changed", publishTo("sym.v1.changed.Binance.Spot")},
		{"subscribe the built-in view", subscribeTo("md.v1.view." + k.Inst + ".trade.BTC")},
		{"subscribe another source's inbox", subscribeTo("_INBOX_md_" + theirs + ".>")},
		{"subscribe the plane's inbox", subscribeTo("_INBOX_md.>")},
		{"subscribe td.evt", subscribeTo("td.evt.>")},
	} {
		nc, err := dial(mine)
		if err != nil {
			return err
		}
		err = expectDenied(nc, c.do)
		nc.Close()
		if err != nil {
			return fmt.Errorf("natsdev: source of %s: %s: %w", k.Inst, c.what, err)
		}
	}
	if nc, err := dial(mine, "td.order.>"); err == nil {
		nc.Close()
		return fmt.Errorf("natsdev: source of %s: a user with permissions of its own connected", k.Inst)
	} else if !strings.Contains(strings.ToLower(err.Error()), "authorization") {
		return fmt.Errorf("natsdev: source of %s: widened user: %w", k.Inst, err)
	}
	return nil
}
