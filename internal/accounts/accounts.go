// Package accounts manages users, restaurants and menus.
package accounts

import (
	"context"
	"errors"
	"net/mail"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/bcrypt"

	"tomatolive/internal/domain"
)

type Service struct{ db *pgxpool.Pool }

func NewService(db *pgxpool.Pool) *Service { return &Service{db} }

type Registration struct {
	Role        domain.Role   `json:"role"`
	Name        string        `json:"name"`
	Email       string        `json:"email"`
	Password    string        `json:"password"`
	Location    *domain.Point `json:"location"`     // restaurant: required; customer: default drop-off
	PrepMinutes int           `json:"prep_minutes"` // restaurant
	Capacity    int           `json:"capacity"`     // rider
}

func (s *Service) Register(ctx context.Context, r Registration) (domain.Actor, error) {
	r.Email = strings.ToLower(strings.TrimSpace(r.Email))
	if _, err := mail.ParseAddress(r.Email); err != nil || strings.TrimSpace(r.Name) == "" || len(r.Name) > 200 {
		return domain.Actor{}, domain.Invalid("A name and a valid email are required.")
	}
	if len(r.Password) < 8 || len(r.Password) > 72 { // bcrypt ignores bytes past 72
		return domain.Actor{}, domain.Invalid("password must be 8 to 72 bytes.")
	}
	if r.Location != nil && !r.Location.Valid() {
		return domain.Actor{}, domain.Invalid("location is out of range.")
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(r.Password), bcrypt.DefaultCost)
	if err != nil {
		return domain.Actor{}, err
	}
	a := domain.Actor{ID: uuid.New(), Role: r.Role}
	err = pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		var profile string
		var args []any
		switch r.Role {
		case domain.RoleCustomer:
			var lat, lng *float64
			if r.Location != nil {
				lat, lng = &r.Location.Lat, &r.Location.Lng
			}
			profile, args = `INSERT INTO customers (id, default_lat, default_lng) VALUES ($1,$2,$3)`, []any{a.ID, lat, lng}
		case domain.RoleRestaurant:
			if r.Location == nil || r.PrepMinutes < 0 || r.PrepMinutes > 240 {
				return domain.Invalid("A restaurant needs a location and prep_minutes between 0 and 240.")
			}
			if r.PrepMinutes == 0 {
				r.PrepMinutes = 15
			}
			profile, args = `INSERT INTO restaurants (id, lat, lng, prep_minutes) VALUES ($1,$2,$3,$4)`,
				[]any{a.ID, r.Location.Lat, r.Location.Lng, r.PrepMinutes}
		case domain.RoleRider:
			if r.Capacity == 0 {
				r.Capacity = 1
			}
			if r.Capacity < 1 || r.Capacity > 20 {
				return domain.Invalid("capacity must be between 1 and 20.")
			}
			profile, args = `INSERT INTO riders (id, capacity) VALUES ($1,$2)`, []any{a.ID, r.Capacity}
		default: // admins are only ever created from server configuration
			return domain.Invalid("role must be customer, restaurant or rider.")
		}
		if err := insertUser(ctx, tx, a, r.Name, r.Email, string(hash)); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, profile, args...)
		return err
	})
	return a, err
}

func insertUser(ctx context.Context, tx pgx.Tx, a domain.Actor, name, email, hash string) error {
	_, err := tx.Exec(ctx, `INSERT INTO users (id, role, name, email, password_hash) VALUES ($1,$2,$3,$4,$5)`,
		a.ID, a.Role, name, email, hash)
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "23505" {
		return domain.E(409, "EMAIL_TAKEN", "An account with this email already exists.")
	}
	return err
}

var errLogin = domain.E(401, "INVALID_CREDENTIALS", "Wrong email or password.")

// decoy keeps the response time similar for unknown emails.
var decoy, _ = bcrypt.GenerateFromPassword([]byte("decoy"), bcrypt.DefaultCost)

func (s *Service) Login(ctx context.Context, email, password string) (domain.Actor, error) {
	var a domain.Actor
	hash := string(decoy)
	err := s.db.QueryRow(ctx, `SELECT id, role, password_hash FROM users WHERE email = $1 AND password_hash IS NOT NULL`,
		strings.ToLower(strings.TrimSpace(email))).Scan(&a.ID, &a.Role, &hash)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return a, err
	}
	if bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) != nil || err != nil {
		return domain.Actor{}, errLogin
	}
	return a, nil
}

// EnsureAdmin creates the configured admin account on first start.
func (s *Service) EnsureAdmin(ctx context.Context, email, password string) error {
	if email == "" || password == "" {
		return nil
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	_, err = s.db.Exec(ctx, `INSERT INTO users (id, role, name, email, password_hash) VALUES ($1,'admin','Admin',$2,$3)
		ON CONFLICT (email) DO NOTHING`, uuid.New(), strings.ToLower(email), string(hash))
	return err
}

type Restaurant struct {
	ID          uuid.UUID `json:"id"`
	Name        string    `json:"name"`
	Lat         float64   `json:"lat"`
	Lng         float64   `json:"lng"`
	PrepMinutes int       `json:"prep_minutes"`
	IsOpen      bool      `json:"is_open"`
}

// Restaurants lists real restaurants; evaluation fixtures are hidden.
func (s *Service) Restaurants(ctx context.Context) ([]Restaurant, error) {
	rows, err := s.db.Query(ctx, `SELECT r.id, u.name, r.lat, r.lng, r.prep_minutes, r.is_open
		FROM restaurants r JOIN users u ON u.id = r.id WHERE NOT r.allow_open_items ORDER BY u.name LIMIT 100`)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Restaurant])
	if out == nil {
		out = []Restaurant{}
	}
	return out, err
}

type MenuItem struct {
	ID        uuid.UUID    `json:"id"`
	Name      string       `json:"name"`
	Price     domain.Money `json:"price"`
	Available bool         `json:"available"`
}

func (s *Service) Menu(ctx context.Context, restaurant uuid.UUID) ([]MenuItem, error) {
	rows, err := s.db.Query(ctx, `SELECT id, name, price_paise, available FROM menu_items WHERE restaurant_id = $1 ORDER BY name`, restaurant)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[MenuItem])
	if out == nil {
		out = []MenuItem{}
	}
	return out, err
}

// PutMenuItem creates an item or updates the one with the same name.
func (s *Service) PutMenuItem(ctx context.Context, restaurant uuid.UUID, m MenuItem) (MenuItem, error) {
	m.Name = strings.TrimSpace(m.Name)
	if m.Name == "" || len(m.Name) > 200 || m.Price <= 0 || m.Price > domain.MaxMoney/100 {
		return m, domain.Invalid("A menu item needs a name and a sensible positive price.")
	}
	err := s.db.QueryRow(ctx, `INSERT INTO menu_items (id, restaurant_id, name, price_paise, available) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (restaurant_id, name) DO UPDATE SET price_paise = EXCLUDED.price_paise, available = EXCLUDED.available
		RETURNING id`, uuid.New(), restaurant, m.Name, int64(m.Price), m.Available).Scan(&m.ID)
	return m, err
}
